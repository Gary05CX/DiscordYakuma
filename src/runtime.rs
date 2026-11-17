//! A single ordered Gateway reader enqueues work before any asynchronous reference lookup.
//! It implements heartbeat ACK, reconnect/resume, invalid-session handling and bounded control tasks.
use crate::{
    app::{Services, Worker},
    commands::{ChannelKind, CommandRequest, Commands},
    config::Config,
    context::ConversationContext,
    conversation::Conversation,
    discord::{DeliveryRejected, DiscordRest, Gateway, observation, snapshot},
    journal::{Journal, JournalError},
    model::{Embedder, Embeddings, XaiModel},
    scheduler::{ACTIVE_LIMIT, Completion, QUEUE_LIMIT, Scheduler},
    store::Store,
    tools::{Searxng, Tesseract},
    types::*,
};
use anyhow::{Context, Result, ensure};
use futures_util::{SinkExt, StreamExt};
use reqwest::Method;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_util::sync::CancellationToken;

pub fn report(kind: &str) {
    eprintln!("{}", json!({"kind":kind}));
}
const DISCORD_DM: u64 = 1;
const CONTROL_LIMIT: usize = 16;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DmImportAction {
    NotDirectMessage,
    Drop,
    Import,
    Lookup,
}
pub fn gateway_channel_type(data: &Value, cached: Option<u64>) -> Option<u64> {
    data.get("channel_type")
        .and_then(Value::as_u64)
        .or_else(|| data["channel"]["type"].as_u64())
        .or(cached)
}
pub fn allowlisted_dm_import(
    has_guild: bool,
    is_bot: bool,
    author: &str,
    allowed: &HashSet<String>,
    channel_type: Option<u64>,
) -> DmImportAction {
    if has_guild {
        return DmImportAction::NotDirectMessage;
    }
    if is_bot || !allowed.contains(author) {
        return DmImportAction::Drop;
    }
    match channel_type {
        Some(DISCORD_DM) => DmImportAction::Import,
        Some(_) => DmImportAction::Drop,
        None => DmImportAction::Lookup,
    }
}
pub fn overflow_should_reply_busy(
    bot: bool,
    mentioned: bool,
    possible_reply: bool,
    installed: bool,
) -> bool {
    !bot && (mentioned || possible_reply || installed)
}
#[derive(Default)]
pub struct IoProbe {
    pub sends: std::sync::Mutex<Vec<(String, String, String)>>,
    pub defers: std::sync::Mutex<Vec<(String, String, bool)>>,
    pub edits: std::sync::Mutex<Vec<(String, String, String)>>,
    pub channels: std::sync::Mutex<HashMap<String, Value>>,
}
struct ControlPool {
    tx: mpsc::UnboundedSender<futures_util::future::BoxFuture<'static, Result<()>>>,
}
impl ControlPool {
    fn new() -> Self {
        let (tx, mut rx) =
            mpsc::unbounded_channel::<futures_util::future::BoxFuture<'static, Result<()>>>();
        let permits = Arc::new(Semaphore::new(CONTROL_LIMIT));
        tokio::spawn(async move {
            while let Some(future) = rx.recv().await {
                let Ok(permit) = permits.clone().acquire_owned().await else {
                    break;
                };
                tokio::spawn(async move {
                    let _permit = permit;
                    if future.await.is_err() {
                        report("discord_control_failed");
                    }
                });
            }
        });
        Self { tx }
    }
    fn spawn(&self, future: futures_util::future::BoxFuture<'static, Result<()>>) {
        if let Err(error) = self.tx.send(future) {
            tokio::spawn(async move {
                if error.0.await.is_err() {
                    report("discord_control_failed");
                }
            });
        }
    }
}
pub struct Dispatcher {
    services: Services,
    rest: Arc<DiscordRest>,
    scheduler: Scheduler,
    installed: Arc<RwLock<HashSet<String>>>,
    channels: HashMap<String, Scope>,
    channel_types: HashMap<String, u64>,
    control_pool: ControlPool,
    stop: CancellationToken,
    probe: Option<Arc<IoProbe>>,
}
impl Dispatcher {
    async fn new(config: Arc<Config>, stop: CancellationToken) -> Result<Self> {
        let store = Store::open(config.database.clone()).await?;
        let journal = Journal::open(config.spool_dir.clone(), store.clone()).await?;
        store.recover().await?;
        let provisional = DiscordRest::new(
            config.token.clone(),
            String::new(),
            config.peers.ids.clone(),
        )?;
        let me = provisional.request(Method::GET, "/users/@me", None).await?;
        let bot_id = me["id"].as_str().context("bot id")?.to_owned();
        let rest = Arc::new(DiscordRest::new(
            config.token.clone(),
            bot_id,
            config.peers.ids.clone(),
        )?);
        let embedder: Option<Arc<dyn Embeddings>> = config
            .embedding
            .clone()
            .map(Embedder::new)
            .transpose()?
            .map(|v| Arc::new(v) as Arc<dyn Embeddings>);
        let context = ConversationContext {
            store: store.clone(),
            discord: rest.clone(),
            embedder: embedder.clone(),
            image_reader: if config.ocr {
                Some(Arc::new(Tesseract::new()?))
            } else {
                None
            },
            min_similarity: config.min_similarity,
            limits: config.limits.clone(),
        };
        let conversation = Arc::new(Conversation {
            model: Arc::new(XaiModel::new(
                config.routes.clone(),
                config.failover.clone(),
            )?),
            search: config
                .searxng_url
                .clone()
                .map(Searxng::new)
                .transpose()?
                .map(|v| Arc::new(v) as Arc<dyn crate::tools::WebSearch>),
            memory: embedder.as_ref().map(|_| context.clone()),
        });
        let worker = Worker {
            store: store.clone(),
            journal: journal.clone(),
            discord: rest.clone(),
            context,
            conversation,
            peers: config.peers.clone(),
        };
        let commands = Commands {
            config: config.clone(),
            store: store.clone(),
            journal,
            embedder,
        };
        let scheduler = Scheduler::new();
        let installed = store
            .records("channel")
            .await?
            .into_iter()
            .filter_map(|v| serde_json::from_value::<Scope>(v).ok())
            .filter(|s| s.installed_at.is_some())
            .map(|s| s.channel_id)
            .collect();
        let app = Self {
            services: Services { worker, commands },
            rest,
            scheduler,
            installed: Arc::new(RwLock::new(installed)),
            channels: HashMap::new(),
            channel_types: HashMap::new(),
            control_pool: ControlPool::new(),
            stop,
            probe: None,
        };
        for turn in store.pending().await? {
            while app.scheduler.available() == 0 {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let worker = app.services.worker.clone();
            let id = turn.id.clone();
            let stop = app.stop.clone();
            app.submit(
                turn.scope.key(),
                Box::pin(async move {
                    if let Err(e) = worker.process(&id).await {
                        if e.is::<JournalError>() {
                            stop.cancel();
                        }
                        return Err(e);
                    }
                    Ok(())
                }),
            );
        }
        Ok(app)
    }
    fn submit(
        &self,
        key: String,
        future: futures_util::future::BoxFuture<'static, Result<()>>,
    ) -> bool {
        let stop = self.stop.clone();
        match self.scheduler.submit(key, Duration::from_secs(625), future) {
            Ok(ticket) => {
                // One lightweight completion watcher per admitted job, bounded by the same 72 admissions.
                tokio::spawn(async move {
                    if matches!(
                        ticket.done.await,
                        Ok(Completion::Failed | Completion::TimedOut)
                    ) {
                        report("task_failed");
                    }
                    if stop.is_cancelled() {
                        ticket.cancel.cancel();
                    }
                });
                true
            }
            Err(_) => false,
        }
    }
    fn control(&self, future: futures_util::future::BoxFuture<'static, Result<()>>) {
        self.control_pool.spawn(future);
    }
    pub fn enqueue_control(&self, future: futures_util::future::BoxFuture<'static, Result<()>>) {
        self.control_pool.spawn(future);
    }
    pub fn scheduler(&self) -> &Scheduler {
        &self.scheduler
    }
    fn spawn_notice(&self, future: futures_util::future::BoxFuture<'static, Result<()>>) {
        tokio::spawn(async move {
            if future.await.is_err() {
                report("discord_control_failed");
            }
        });
    }
    pub fn for_tests(
        services: Services,
        rest: Arc<DiscordRest>,
        installed: HashSet<String>,
        probe: Arc<IoProbe>,
    ) -> Self {
        Self {
            services,
            rest,
            scheduler: Scheduler::new(),
            installed: Arc::new(RwLock::new(installed)),
            channels: HashMap::new(),
            channel_types: HashMap::new(),
            control_pool: ControlPool::new(),
            stop: CancellationToken::new(),
            probe: Some(probe),
        }
    }
    fn import_allowlisted_dm(
        &self,
        id: String,
        channel: String,
        author: &str,
        user: Value,
        text: String,
    ) {
        Self::queue_allowlisted_dm(
            &self.scheduler,
            self.rest.clone(),
            self.services.commands.clone(),
            self.stop.clone(),
            self.probe.clone(),
            id,
            channel,
            author.to_owned(),
            user,
            text,
        );
    }
    fn queue_allowlisted_dm(
        scheduler: &Scheduler,
        rest: Arc<DiscordRest>,
        commands: Commands,
        stop: CancellationToken,
        probe: Option<Arc<IoProbe>>,
        id: String,
        channel: String,
        author: String,
        user: Value,
        text: String,
    ) {
        let stop_watch = stop.clone();
        match scheduler.submit(
            format!("dm-import:{author}"),
            Duration::from_secs(625),
            Box::pin(async move {
                let invocation = CommandInvocation {
                    id: format!("dm:{id}"),
                    guild_id: None,
                    channel_id: Some(channel.clone()),
                    actor_id: user["id"].as_str().unwrap_or("").into(),
                    nickname: user["global_name"]
                        .as_str()
                        .or_else(|| user["username"].as_str())
                        .unwrap_or("使用者")
                        .into(),
                    command_name: "remember".into(),
                    occurred_at: now(),
                    input_text: Some(text),
                };
                let r = CommandRequest {
                    invocation,
                    scope: None,
                    channel_kind: ChannelKind::Dm,
                    manage_channels: false,
                    bot_view: false,
                    bot_send: false,
                    bot_history: false,
                };
                let result = commands.execute(&r).await;
                let result = match result {
                    Ok(v) => v,
                    Err(e) => {
                        if e.is::<JournalError>() {
                            stop.cancel();
                        }
                        return Err(e);
                    }
                };
                if let Some(reply) = result.reply {
                    let sent = if let Some(probe) = probe {
                        probe
                            .sends
                            .lock()
                            .expect("io probe")
                            .push((channel, id, reply.clone()));
                        Ok(())
                    } else {
                        rest.send(&channel, &id, &reply).await.map(|_| ())
                    };
                    commands
                        .reply_status(
                            r.invocation.id,
                            if sent.is_ok() {
                                "sent"
                            } else if sent.as_ref().is_err_and(|e| e.is::<DeliveryRejected>()) {
                                "failed"
                            } else {
                                "unknown"
                            },
                        )
                        .await?;
                }
                Ok(())
            }),
        ) {
            Ok(ticket) => {
                tokio::spawn(async move {
                    if matches!(
                        ticket.done.await,
                        Ok(Completion::Failed | Completion::TimedOut)
                    ) {
                        report("task_failed");
                    }
                    if stop_watch.is_cancelled() {
                        ticket.cancel.cancel();
                    }
                });
            }
            Err(_) => {}
        }
    }
    pub fn dispatch(&mut self, name: &str, mut data: Value) {
        match name {
            "GUILD_CREATE" => {
                let guild = data["id"].clone();
                for mut c in data["channels"].as_array().cloned().unwrap_or_default() {
                    c["guild_id"] = guild.clone();
                    self.channel(c, false);
                }
            }
            "CHANNEL_CREATE" => self.channel(data, false),
            "CHANNEL_UPDATE" => self.channel(data, true),
            "CHANNEL_DELETE" => {
                if let Some(id) = data["id"].as_str() {
                    self.channels.remove(id);
                }
            }
            "MESSAGE_CREATE" => self.message(data, false),
            "MESSAGE_UPDATE" => {
                if data["author"]["bot"] == true
                    && data["author"]["id"]
                        .as_str()
                        .is_some_and(|id| self.services.commands.config.peers.ids.contains(id))
                    && data["content"].as_str().is_some_and(|s| s != THINKING)
                {
                    data["type"] = json!(19);
                    self.message(data, true);
                }
            }
            "INTERACTION_CREATE" if data["type"] == 2 => {
                self.command(data);
            }
            _ => {}
        }
    }
    fn channel(&mut self, data: Value, changed: bool) {
        if let (Some(id), Some(ty)) = (data["id"].as_str(), data["type"].as_u64()) {
            self.channel_types.insert(id.to_owned(), ty);
        }
        let Some(scope) = observation(&data) else {
            return;
        };
        let age_changed = self
            .channels
            .get(&scope.channel_id)
            .is_some_and(|s| s.adult != scope.adult);
        if self.channels.len() >= 4096 && !self.channels.contains_key(&scope.channel_id) {
            self.channels.clear();
        }
        self.channels
            .insert(scope.channel_id.clone(), scope.clone());
        if changed && age_changed {
            // Age observations must invalidate active turns immediately, not wait behind their lane.
            let journal = self.services.worker.journal.clone();
            let stop = self.stop.clone();
            self.control(Box::pin(async move {
                if let Err(e) = journal.append(Entry::Channel { scope }).await {
                    stop.cancel();
                    return Err(e);
                }
                Ok(())
            }));
        }
    }
    fn message(&self, data: Value, peer_final: bool) {
        let author = data["author"]["id"].as_str().unwrap_or("");
        if author == self.rest.bot_id()
            || !data["webhook_id"].is_null()
            || !matches!(data["type"].as_u64(), Some(0 | 19))
        {
            return;
        }
        let bot = data["author"]["bot"].as_bool().unwrap_or(false);
        let Some(channel) = data["channel_id"].as_str() else {
            return;
        };
        let Some(id) = data["id"].as_str() else {
            return;
        };
        let id = id.to_owned();
        let channel = channel.to_owned();
        let guild = data["guild_id"].as_str().map(str::to_owned);
        let cached_type = self.channel_types.get(&channel).copied();
        match allowlisted_dm_import(
            guild.is_some(),
            bot,
            author,
            &self.services.commands.config.allowed_memory_users,
            gateway_channel_type(&data, cached_type),
        ) {
            DmImportAction::NotDirectMessage => {}
            DmImportAction::Drop => return,
            DmImportAction::Import => {
                let Some(user) = data.get("author") else {
                    return;
                };
                self.import_allowlisted_dm(
                    id.clone(),
                    channel.clone(),
                    author,
                    user.clone(),
                    data["content"].as_str().unwrap_or("").to_owned(),
                );
                return;
            }
            DmImportAction::Lookup => {
                let Some(user) = data.get("author") else {
                    return;
                };
                let rest = self.rest.clone();
                let probe = self.probe.clone();
                let scheduler = self.scheduler.clone();
                let commands = self.services.commands.clone();
                let stop = self.stop.clone();
                let author = author.to_owned();
                let user = user.clone();
                let text = data["content"].as_str().unwrap_or("").to_owned();
                let id = id.clone();
                let channel = channel.clone();
                self.control(Box::pin(async move {
                    let ty = if let Some(probe) = &probe {
                        probe
                            .channels
                            .lock()
                            .expect("io probe")
                            .get(&channel)
                            .and_then(|v| v["type"].as_u64())
                    } else {
                        rest.channel(&channel)
                            .await
                            .ok()
                            .and_then(|v| v["type"].as_u64())
                    };
                    if ty == Some(DISCORD_DM) {
                        Dispatcher::queue_allowlisted_dm(
                            &scheduler, rest, commands, stop, probe, id, channel, author, user,
                            text,
                        );
                    }
                    Ok(())
                }));
                return;
            }
        }
        if bot && !self.services.commands.config.peers.ids.contains(author) {
            return;
        }
        let installed = self
            .installed
            .read()
            .expect("installed lock")
            .contains(&channel);
        if bot && !installed {
            return;
        }
        let mentioned = data["content"].as_str().is_some_and(|text| {
            text.contains(&format!("<@{}>", self.rest.bot_id()))
                || text.contains(&format!("<@!{}>", self.rest.bot_id()))
        }) && data["mentions"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|u| u["id"] == self.rest.bot_id());
        let possible_reply = data["type"] == 19
            && data["message_reference"]["channel_id"] == channel
            && data["message_reference"]["message_id"].is_string();
        if !installed && !mentioned && !possible_reply {
            return;
        }
        let scope = self.channels.get(&channel).cloned();
        let rest = self.rest.clone();
        let services = self.services.clone();
        let stop = self.stop.clone();
        let fallback_channel = channel.clone();
        let reference = id.clone();
        let accepted = self.submit(
            format!("channel:{}:{channel}", guild.as_deref().unwrap_or("")),
            Box::pin(async move {
                let scope = if let Some(s) = scope {
                    s
                } else {
                    let c = rest.channel(&channel).await?;
                    let Some(s) = observation(&c) else {
                        return Ok(());
                    };
                    s
                };
                let mut data = data;
                if peer_final {
                    data = rest
                        .request(
                            Method::GET,
                            &format!("/channels/{channel}/messages/{id}"),
                            None,
                        )
                        .await?;
                }
                let mut failed = false;
                let trigger = if mentioned {
                    Some(Trigger::Mention)
                } else if possible_reply {
                    let inline = data["referenced_message"]["author"]["id"]
                        .as_str()
                        .map(str::to_owned);
                    let author = if let Some(a) = inline {
                        Ok(a)
                    } else {
                        rest.reference_author(
                            &channel,
                            data["message_reference"]["message_id"]
                                .as_str()
                                .unwrap_or(""),
                        )
                        .await
                    };
                    match author {
                        Ok(a) if a == rest.bot_id() => Some(Trigger::Reply),
                        Err(_) => {
                            failed = true;
                            installed.then_some(Trigger::Installed)
                        }
                        _ => installed.then_some(Trigger::Installed),
                    }
                } else {
                    installed.then_some(Trigger::Installed)
                };
                let message = snapshot(&data, rest.bot_id())?;
                if let Err(e) = services
                    .intake(scope, message, trigger, installed, peer_final, failed)
                    .await
                {
                    if e.is::<JournalError>() {
                        stop.cancel();
                    }
                    return Err(e);
                }
                Ok(())
            }),
        );
        if !accepted && overflow_should_reply_busy(bot, mentioned, possible_reply, installed) {
            let rest = self.rest.clone();
            let probe = self.probe.clone();
            self.spawn_notice(Box::pin(async move {
                if let Some(probe) = probe {
                    probe.sends.lock().expect("io probe").push((
                        fallback_channel,
                        reference,
                        BUSY.to_owned(),
                    ));
                    return Ok(());
                }
                rest.send(&fallback_channel, &reference, BUSY).await?;
                Ok(())
            }));
        }
    }
    fn command(&self, data: Value) {
        let name = data["data"]["name"].as_str().unwrap_or("");
        if ![
            "install",
            "uninstall",
            "remember",
            "help",
            "author",
            "usage",
        ]
        .contains(&name)
        {
            return;
        }
        let Some(channel) = data["channel_id"].as_str().map(str::to_owned) else {
            return;
        };
        let Some(id) = data["id"].as_str().map(str::to_owned) else {
            return;
        };
        let Some(token) = data["token"].as_str().map(str::to_owned) else {
            return;
        };
        let application = data["application_id"].as_str().unwrap_or("").to_owned();
        let guild = data["guild_id"].as_str().map(str::to_owned);
        let private = guild.is_some();
        let mut c = data["channel"].clone();
        if let Some(g) = &guild {
            c["guild_id"] = json!(g);
        }
        let scope = observation(&c).or_else(|| self.channels.get(&channel).cloned());
        let kind = if scope.is_some() {
            ChannelKind::GuildText
        } else if guild.is_none() && (c["type"] == 1 || data["context"] == 1) {
            ChannelKind::Dm
        } else {
            ChannelKind::Other
        };
        let user = if data["member"]["user"].is_object() {
            &data["member"]["user"]
        } else {
            &data["user"]
        };
        let bits = |v: &Value| v.as_str().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
        let member_perms = bits(&data["member"]["permissions"]);
        let bot_perms = bits(&data["app_permissions"]);
        let r = CommandRequest {
            invocation: CommandInvocation {
                id: id.clone(),
                guild_id: guild.clone(),
                channel_id: Some(channel.clone()),
                actor_id: user["id"].as_str().unwrap_or("").into(),
                nickname: data["member"]["nick"]
                    .as_str()
                    .or_else(|| user["global_name"].as_str())
                    .or_else(|| user["username"].as_str())
                    .unwrap_or("使用者")
                    .into(),
                command_name: name.into(),
                occurred_at: now(),
                input_text: data["data"]["options"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|v| v["name"] == "content")
                    .and_then(|v| v["value"].as_str())
                    .map(str::to_owned),
            },
            scope,
            channel_kind: kind,
            manage_channels: member_perms & 16 != 0 || member_perms & 8 != 0,
            bot_view: bot_perms & 1024 != 0 || bot_perms & 8 != 0,
            bot_send: bot_perms & 2048 != 0 || bot_perms & 8 != 0,
            bot_history: bot_perms & 65536 != 0 || bot_perms & 8 != 0,
        };
        let rest = self.rest.clone();
        let commands = self.services.commands.clone();
        let installed = self.installed.clone();
        let stop = self.stop.clone();
        // ACK starts immediately and does not share the 16-permit control pool, so a
        // saturated pool cannot swallow the Discord three-second acknowledgement window.
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        let ack_rest = rest.clone();
        let ack_id = id.clone();
        let ack_token = token.clone();
        let probe = self.probe.clone();
        tokio::spawn(async move {
            if let Some(probe) = probe {
                probe
                    .defers
                    .lock()
                    .expect("io probe")
                    .push((ack_id, ack_token, private));
                let _ = ack_tx.send(Ok(()));
                return;
            }
            let _ = ack_tx.send(
                ack_rest
                    .interaction_defer(&ack_id, &ack_token, private)
                    .await,
            );
        });
        let busy_rest = rest.clone();
        let busy_app = application.clone();
        let busy_token = token.clone();
        let key = if let Some(g) = guild {
            format!("channel:{g}:{channel}")
        } else {
            format!("dm-import:{}", r.invocation.actor_id)
        };
        let accepted = self.submit(
            key,
            Box::pin(async move {
                ack_rx.await.context("interaction acknowledgement lost")??;
                let result = commands.execute(&r).await;
                let result = match result {
                    Ok(v) => v,
                    Err(e) => {
                        if e.is::<JournalError>() {
                            stop.cancel();
                        }
                        return Err(e);
                    }
                };
                if let Some(enabled) = result.enabled {
                    let mut set = installed.write().expect("installed lock");
                    if enabled {
                        set.insert(channel);
                    } else {
                        set.remove(&channel);
                    }
                }
                if let Some(reply) = result.reply {
                    let response = rest.interaction_edit(&application, &token, &reply).await;
                    commands
                        .reply_status(
                            id,
                            if response.is_ok() {
                                "sent"
                            } else if response.as_ref().is_err_and(|e| e.is::<DeliveryRejected>()) {
                                "failed"
                            } else {
                                "unknown"
                            },
                        )
                        .await?;
                }
                Ok(())
            }),
        );
        if !accepted {
            let probe = self.probe.clone();
            self.spawn_notice(Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(500)).await;
                if let Some(probe) = probe {
                    probe.edits.lock().expect("io probe").push((
                        busy_app,
                        busy_token,
                        BUSY.to_owned(),
                    ));
                    return Ok(());
                }
                busy_rest
                    .interaction_edit(&busy_app, &busy_token, BUSY)
                    .await
            }));
        }
    }
    async fn shutdown(&self) {
        self.scheduler.shutdown();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(25);
        while self.scheduler.available() < ACTIVE_LIMIT + QUEUE_LIMIT
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if self.services.worker.journal.flush().await.is_err() {
            report("journal_shutdown_flush_failed");
        }
    }
}

pub async fn run(config: Config) -> Result<()> {
    let config = Arc::new(config);
    let stop = CancellationToken::new();
    let mut app = Dispatcher::new(config.clone(), stop.clone()).await?;
    let loop_stop = stop.clone();
    let mut signals = Box::pin(async move {
        #[cfg(unix)]
        {
            let mut terminate =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
            tokio::select! {r=tokio::signal::ctrl_c()=>r?,_=terminate.recv()=>{}};
        }
        #[cfg(not(unix))]
        {
            tokio::signal::ctrl_c().await?;
        }
        loop_stop.cancel();
        Ok::<(), anyhow::Error>(())
    });
    let result = tokio::select! {r=gateway_loop(&config,&mut app)=>r,r=&mut signals=>r};
    stop.cancel();
    app.shutdown().await;
    result
}
async fn gateway_loop(config: &Config, app: &mut Dispatcher) -> Result<()> {
    let gateway = app.rest.request(Method::GET, "/gateway/bot", None).await?;
    let mut remaining = gateway["session_start_limit"]["remaining"]
        .as_u64()
        .unwrap_or(1);
    let mut reset = tokio::time::Instant::now()
        + Duration::from_millis(
            gateway["session_start_limit"]["reset_after"]
                .as_u64()
                .unwrap_or(86400000),
        );
    let total = gateway["session_start_limit"]["total"]
        .as_u64()
        .unwrap_or(1);
    let reset_after = gateway["session_start_limit"]["reset_after"]
        .as_u64()
        .unwrap_or(86400000);
    let initial = gateway["url"]
        .as_str()
        .unwrap_or("wss://gateway.discord.gg")
        .to_owned();
    let mut url = initial.clone();
    let mut session = None::<String>;
    let mut sequence = None::<u64>;
    let mut backoff = 1;
    while !app.stop.is_cancelled() {
        if session.is_none() {
            if tokio::time::Instant::now() >= reset {
                remaining = total;
                reset = tokio::time::Instant::now() + Duration::from_millis(reset_after);
            }
            if remaining == 0 {
                tokio::select! {_=app.stop.cancelled()=>break,_=tokio::time::sleep_until(reset)=>{}};
                continue;
            }
        }
        let parsed = url::Url::parse(&url)?;
        ensure!(
            parsed.scheme() == "wss"
                && parsed
                    .host_str()
                    .is_some_and(|h| h == "gateway.discord.gg" || h.ends_with(".discord.gg")),
            "invalid Discord Gateway endpoint"
        );
        let address = format!("{}/?v=10&encoding=json", url.trim_end_matches('/'));
        let connected = tokio::time::timeout(
            Duration::from_secs(15),
            tokio_tungstenite::connect_async(address),
        )
        .await;
        let (mut socket, _) = match connected {
            Ok(Ok(v)) => v,
            _ => {
                report("gateway_connect_failed");
                tokio::select! {_=app.stop.cancelled()=>break,_=tokio::time::sleep(Duration::from_secs(backoff))=>{}}
                backoff = (backoff * 2).min(30);
                continue;
            }
        };
        let hello = tokio::time::timeout(Duration::from_secs(10), socket.next()).await?;
        let hello = hello.context("gateway hello missing")??;
        let hello: Value = serde_json::from_str(hello.to_text()?)?;
        ensure!(hello["op"] == 10, "gateway hello expected");
        let interval = hello["d"]["heartbeat_interval"]
            .as_u64()
            .context("heartbeat interval")?;
        ensure!(
            (1000..=120000).contains(&interval),
            "invalid heartbeat interval"
        );
        let jitter = uuid::Uuid::new_v4().as_u128() as u64 % interval;
        let mut heartbeat = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_millis(jitter),
            Duration::from_millis(interval),
        );
        let mut acknowledged = true;
        let identify = if let Some(session) = &session {
            json!({"op":6,"d":{"token":config.token,"session_id":session,"seq":sequence}})
        } else {
            remaining = remaining.saturating_sub(1);
            json!({"op":2,"d":{"token":config.token,"intents":37377,"properties":{"os":"linux","browser":"DiscordYakuma","device":"DiscordYakuma"}}})
        };
        if socket
            .send(WsMessage::Text(identify.to_string()))
            .await
            .is_err()
        {
            continue;
        }
        loop {
            tokio::select! {
                _=app.stop.cancelled()=>{let _=socket.close(None).await;return Ok(());},
                _=heartbeat.tick()=>{if !acknowledged{report("gateway_heartbeat_timeout");break;}acknowledged=false;if socket.send(WsMessage::Text(json!({"op":1,"d":sequence}).to_string())).await.is_err(){break;}},
                item=socket.next()=>{
                    let Some(Ok(message))=item else{break};
                    match message {
                        WsMessage::Ping(v)=>{if socket.send(WsMessage::Pong(v)).await.is_err(){break;}continue;},
                        WsMessage::Close(frame)=>{if let Some(f)=frame {let code=u16::from(f.code);ensure!(![4004,4010,4011,4013,4014].contains(&code),"Discord authentication/intents/sharding rejected");if [4007,4009].contains(&code){session=None;sequence=None;url=initial.clone();}}break;},
                        WsMessage::Text(text) => {
                            let event: Value = match serde_json::from_str(&text) {
                                Ok(v) => v,
                                Err(_) => {
                                    report("gateway_invalid_json");
                                    break;
                                }
                            };
                            if let Some(seq) = event["s"].as_u64() {
                                sequence = Some(seq);
                            }
                            match event["op"].as_u64() {
                                Some(0) => {
                                    let name = event["t"].as_str().unwrap_or("");
                                    if name == "READY" {
                                        session = event["d"]["session_id"].as_str().map(str::to_owned);
                                        url = event["d"]["resume_gateway_url"]
                                            .as_str()
                                            .unwrap_or(&initial)
                                            .into();
                                        backoff = 1;
                                        report("ready");
                                    }
                                    if name == "RESUMED" {
                                        backoff = 1;
                                    }
                                    app.dispatch(name, event["d"].clone());
                                }
                                Some(1) => {
                                    if socket
                                        .send(WsMessage::Text(
                                            json!({"op":1,"d":sequence}).to_string(),
                                        ))
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                }
                                Some(7) => break,
                                Some(9) => {
                                    if event["d"] != true {
                                        session = None;
                                        sequence = None;
                                        url = initial.clone();
                                    }
                                    tokio::time::sleep(Duration::from_secs(2)).await;
                                    break;
                                }
                                Some(11) => acknowledged = true,
                                _ => {}
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        tokio::select! {_=app.stop.cancelled()=>break,_=tokio::time::sleep(Duration::from_secs(backoff))=>{}}
        backoff = (backoff * 2).min(30);
    }
    Ok(())
}
