//! A single ordered Gateway reader enqueues work before any asynchronous reference lookup.
//! It implements heartbeat ACK, reconnect/resume, invalid-session handling and bounded control tasks.
use crate::{
    app::{CHAT_JOB_TIMEOUT, Services, Worker},
    commands::{ChannelKind, CommandRequest, Commands},
    config::Config,
    context::ConversationContext,
    conversation::Conversation,
    discord::{DeliveryRejected, DiscordRest, Gateway, RateLimited, observation, snapshot},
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
use tokio::{
    sync::{Semaphore, mpsc, oneshot},
    task::JoinSet,
    time::Instant,
};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_util::sync::CancellationToken;

pub fn report(kind: &str) {
    eprintln!("{}", json!({"kind":kind}));
}
const DISCORD_DM: u64 = 1;
const CONTROL_LIMIT: usize = 16;
const JOB_TIMEOUT: Duration = Duration::from_secs(625);
// Discord interaction tokens expire after 15 minutes. Leave enough time for
// the entire job, plus a buffer for initial delivery and the clock difference.
const COMMAND_QUEUE_TIMEOUT: Duration =
    Duration::from_secs(15 * 60 - 15).saturating_sub(JOB_TIMEOUT);

#[derive(Clone, Default)]
struct RunStop {
    token: CancellationToken,
    failed: CancellationToken,
}
impl RunStop {
    fn fail(&self) {
        self.failed.cancel();
        self.token.cancel();
    }

    fn finish(&self, result: Result<()>) -> Result<()> {
        if self.failed.is_cancelled() {
            return Err(JournalError.into());
        }
        result
    }
}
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
    permits: Arc<Semaphore>,
}
impl ControlPool {
    fn new() -> Self {
        let (tx, mut rx) =
            mpsc::unbounded_channel::<futures_util::future::BoxFuture<'static, Result<()>>>();
        let permits = Arc::new(Semaphore::new(CONTROL_LIMIT));
        let worker_permits = permits.clone();
        tokio::spawn(async move {
            while let Some(future) = rx.recv().await {
                let Ok(permit) = worker_permits.clone().acquire_owned().await else {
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
        Self { tx, permits }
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
    stop: RunStop,
    intake_tasks: JoinSet<()>,
    intake_tail: HashMap<String, oneshot::Receiver<()>>,
    probe: Option<Arc<IoProbe>>,
}
impl Dispatcher {
    async fn new(config: Arc<Config>, stop: RunStop) -> Result<Self> {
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
            conversation: conversation.clone(),
            peers: config.peers.clone(),
        };
        let commands = Commands {
            catchup: Some(Arc::new(crate::catchup::Catchup {
                discord: rest.clone(),
                conversation,
                peers: config.peers.ids.clone(),
                guards: Default::default(),
            })),
            config: config.clone(),
            store: store.clone(),
            journal,
            embedder,
        };
        let scheduler = Scheduler::new();
        let channels: HashMap<_, _> = store
            .records("channel")
            .await?
            .into_iter()
            .filter_map(|v| serde_json::from_value::<Scope>(v).ok())
            .map(|scope| (scope.channel_id.clone(), scope))
            .collect();
        let installed = channels
            .values()
            .filter(|s| s.installed_at.is_some())
            .map(|s| s.channel_id.clone())
            .collect();
        Ok(Self {
            services: Services { worker, commands },
            rest,
            scheduler,
            installed: Arc::new(RwLock::new(installed)),
            channels,
            channel_types: HashMap::new(),
            control_pool: ControlPool::new(),
            stop,
            intake_tasks: JoinSet::new(),
            intake_tail: HashMap::new(),
            probe: None,
        })
    }

    async fn schedule_recovered(&self) -> Result<()> {
        let store = &self.services.worker.store;
        for turn in store.pending().await? {
            if !self
                .recover_job(&turn.scope.key(), CHAT_JOB_TIMEOUT, || {
                    let worker = self.services.worker.clone();
                    let id = turn.id.clone();
                    Box::pin(async move { worker.process(&id).await })
                })
                .await
            {
                return Ok(());
            }
        }
        for invocation in store.pending_dms().await? {
            let key = format!("dm-import:{}", invocation.actor_id);
            if !self
                .recover_job(&key, JOB_TIMEOUT, || {
                    let commands = self.services.commands.clone();
                    let rest = self.rest.clone();
                    let probe = self.probe.clone();
                    let id = invocation.id.clone();
                    Box::pin(async move { process_dm(commands, rest, probe, id).await })
                })
                .await
            {
                break;
            }
        }
        Ok(())
    }

    async fn recover_job(
        &self,
        key: &str,
        timeout: Duration,
        task: impl Fn() -> futures_util::future::BoxFuture<'static, Result<()>>,
    ) -> bool {
        while !self.stop.token.is_cancelled() {
            if self.submit(key.to_owned(), timeout, task()) {
                return true;
            }
            tokio::select! {
                _ = self.stop.token.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
        }
        false
    }

    fn submit_intake<Work>(
        &mut self,
        key: String,
        timeout: Duration,
        persist: impl Future<Output = Result<Option<String>>> + Send + 'static,
        process: impl FnOnce(String) -> Work + Send + 'static,
    ) -> bool
    where
        Work: Future<Output = Result<()>> + Send,
    {
        let (persisted_tx, persisted_rx) = oneshot::channel();
        if !self.submit(
            key.clone(),
            timeout,
            Box::pin(async move {
                if let Ok(Some(task)) = persisted_rx.await {
                    process(task).await?;
                }
                Ok(())
            }),
        ) {
            return false;
        }
        self.queue_intake(
            key,
            Box::pin(async move {
                let ready = persist.await?;
                let _ = persisted_tx.send(ready);
                Ok(())
            }),
        );
        true
    }

    fn queue_intake(
        &mut self,
        key: String,
        task: futures_util::future::BoxFuture<'static, Result<()>>,
    ) {
        // Keep work ordered within a channel without waiting for generation in that channel.
        while self.intake_tasks.try_join_next().is_some() {}
        self.intake_tail
            .retain(|_, tail| matches!(tail.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        let (done_tx, done_rx) = oneshot::channel();
        let previous = self.intake_tail.insert(key, done_rx);
        let stop = self.stop.clone();
        let permits = self.control_pool.permits.clone();
        self.intake_tasks.spawn(async move {
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            let Ok(_permit) = permits.acquire_owned().await else {
                return;
            };
            if let Err(error) = task.await {
                if error.is::<JournalError>() {
                    stop.fail();
                }
                report("discord_intake_failed");
            }
            let _ = done_tx.send(());
        });
    }
    fn submit(
        &self,
        key: String,
        timeout: Duration,
        future: futures_util::future::BoxFuture<'static, Result<()>>,
    ) -> bool {
        let stop = self.stop.clone();
        let task = Box::pin(async move {
            let result = future.await;
            if result.as_ref().is_err_and(|err| err.is::<JournalError>()) {
                stop.fail();
            }
            result
        });
        match self.scheduler.submit(key, timeout, task) {
            Ok(ticket) => {
                // One lightweight completion watcher per admitted job, bounded by the same 72 admissions.
                tokio::spawn(async move {
                    if matches!(
                        ticket.done.await,
                        Ok(Completion::Failed | Completion::TimedOut)
                    ) {
                        report("task_failed");
                    }
                });
                true
            }
            Err(_) => false,
        }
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
            stop: RunStop::default(),
            intake_tasks: JoinSet::new(),
            intake_tail: HashMap::new(),
            probe: Some(probe),
        }
    }
    fn queue_allowlisted_dm(&mut self, data: Value, id: String, channel: String, lookup: bool) {
        let user = &data["author"];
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
            input_text: data["content"].as_str().map(str::to_owned),
        };
        let commands = self.services.commands.clone();
        let journal = commands.journal.clone();
        let rest = self.rest.clone();
        let lookup_rest = rest.clone();
        let probe = self.probe.clone();
        let lookup_probe = probe.clone();
        let key = format!("dm-import:{}", invocation.actor_id);
        self.submit_intake(
            key,
            JOB_TIMEOUT,
            async move {
                if lookup {
                    let ty = if let Some(probe) = lookup_probe {
                        probe
                            .channels
                            .lock()
                            .expect("io probe")
                            .get(&channel)
                            .and_then(|v| v["type"].as_u64())
                    } else {
                        lookup_rest.channel(&channel).await?["type"].as_u64()
                    };
                    if ty != Some(DISCORD_DM) {
                        return Ok(None);
                    }
                }
                let id = invocation.id.clone();
                journal.append(Entry::DmQueued { invocation }).await?;
                Ok(Some(id))
            },
            move |id| process_dm(commands, rest, probe, id),
        );
    }
    pub fn dispatch(&mut self, name: &str, mut data: Value) {
        match name {
            "GUILD_CREATE" => {
                let guild = data["id"].clone();
                for mut c in data["channels"].as_array().cloned().unwrap_or_default() {
                    c["guild_id"] = guild.clone();
                    self.channel(c);
                }
            }
            "CHANNEL_CREATE" | "CHANNEL_UPDATE" => self.channel(data),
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
    fn channel(&mut self, data: Value) {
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
        if age_changed {
            // Invalidate active turns before persisting further messages in this channel.
            let journal = self.services.worker.journal.clone();
            self.queue_intake(
                scope.key(),
                Box::pin(async move { journal.commit(Entry::Channel { scope }).await }),
            );
        }
    }
    fn message(&mut self, data: Value, peer_final: bool) {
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
            action @ (DmImportAction::Import | DmImportAction::Lookup) => {
                self.queue_allowlisted_dm(data, id, channel, action == DmImportAction::Lookup);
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
        let fallback_channel = channel.clone();
        let reference = id.clone();
        let key = format!("channel:{}:{channel}", guild.as_deref().unwrap_or(""));
        let worker = services.worker.clone();
        let accepted = self.submit_intake(
            key,
            CHAT_JOB_TIMEOUT,
            async move {
                let scope = if let Some(s) = scope {
                    s
                } else {
                    let c = rest.channel(&channel).await?;
                    let Some(s) = observation(&c) else {
                        return Ok(None);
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
                services
                    .record_incoming(scope, message, trigger, installed, peer_final, failed)
                    .await
            },
            move |id| async move { worker.process(&id).await },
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
            "catchup",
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
        let is_catchup = name == "catchup";
        let private = guild.is_some() && !is_catchup;
        let mut c = data["channel"].clone();
        if let Some(g) = &guild {
            c["guild_id"] = json!(g);
        }
        let scope = observation(&c).or_else(|| self.channels.get(&channel).cloned());
        let kind = if scope.is_some() && (!is_catchup || c["type"].as_u64() == Some(0)) {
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
                occurred_at: if is_catchup {
                    data["id"]
                        .as_str()
                        .and_then(|s| s.parse::<u64>().ok())
                        .map(|id| ((id >> 22) + 1_420_070_400_000) as i64)
                        .unwrap_or_else(now)
                } else {
                    now()
                },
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
            bot_view: bot_perms & 1024 != 0 || !is_catchup && bot_perms & 8 != 0,
            bot_send: bot_perms & 2048 != 0 || bot_perms & 8 != 0,
            bot_history: bot_perms & 65536 != 0 || !is_catchup && bot_perms & 8 != 0,
            member_view: member_perms & 1024 != 0,
            member_history: member_perms & 65536 != 0,
            hours: data["data"]["options"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|v| v["name"] == "hours")
                .map(|v| {
                    v["value"]
                        .as_u64()
                        .and_then(|n| usize::try_from(n).ok())
                        .unwrap_or(0)
                }),
        };
        let rest = self.rest.clone();
        let commands = self.services.commands.clone();
        let installed = self.installed.clone();
        let notice_rest = rest.clone();
        let notice_app = application.clone();
        let notice_token = token.clone();
        let notice_id = id.clone();
        let probe = self.probe.clone();
        let deadline = Instant::now() + COMMAND_QUEUE_TIMEOUT;
        let (ack_tx, ack_rx) = oneshot::channel();
        let (started_tx, started_rx) = oneshot::channel();

        // Catch-up has its own immediate single-flight guard, not a queued channel lane.
        let key = if is_catchup {
            format!("catchup:{id}")
        } else if let Some(g) = guild {
            format!("channel:{g}:{channel}")
        } else {
            format!("dm-import:{}", r.invocation.actor_id)
        };
        let accepted = self.submit(
            key,
            JOB_TIMEOUT,
            Box::pin(async move {
                ack_rx.await.context("interaction acknowledgement lost")??;
                if Instant::now() >= deadline || started_tx.send(()).is_err() {
                    return Ok(());
                }
                let result = commands.execute(&r).await?;
                if let Some(enabled) = result.enabled {
                    let mut set = installed.write().expect("installed lock");
                    if enabled {
                        set.insert(channel);
                    } else {
                        set.remove(&channel);
                    }
                }
                if let Some(reply) = result.public.or(result.reply) {
                    let response =
                        edit_interaction(&rest, probe.as_deref(), &application, &token, &reply)
                            .await;
                    commands
                        .reply_status(
                            id,
                            if response.is_ok() {
                                "sent"
                            } else if response
                                .as_ref()
                                .is_err_and(|e| e.is::<DeliveryRejected>() || e.is::<RateLimited>())
                            {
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
        // ACK independently of the conversation and control pools. A queued
        // command must claim its start before the notice task times out.
        let probe = self.probe.clone();
        self.spawn_notice(Box::pin(async move {
            let ack = if let Some(probe) = &probe {
                probe.defers.lock().expect("io probe").push((
                    notice_id,
                    notice_token.clone(),
                    private,
                ));
                Ok(())
            } else {
                notice_rest
                    .interaction_defer(&notice_id, &notice_token, private)
                    .await
            };
            if let Err(error) = ack {
                let _ = ack_tx.send(Err(error));
                anyhow::bail!("discord acknowledgement failed");
            }
            let _ = ack_tx.send(Ok(()));
            if !accepted
                || !matches!(
                    tokio::time::timeout_at(deadline, started_rx).await,
                    Ok(Ok(()))
                )
            {
                edit_interaction(
                    &notice_rest,
                    probe.as_deref(),
                    &notice_app,
                    &notice_token,
                    BUSY,
                )
                .await?;
            }
            Ok(())
        }));
    }
    async fn shutdown(&mut self) -> Result<()> {
        self.scheduler.shutdown();
        tokio::time::timeout(Duration::from_secs(25), async {
            // The workers are cancelled, but accepted receipts must finish persisting.
            while self.intake_tasks.join_next().await.is_some() {}
            while self.scheduler.available() < ACTIVE_LIMIT + QUEUE_LIMIT {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            self.services.worker.journal.flush().await
        })
        .await
        .context("shutdown timed out")?
    }
}

async fn process_dm(
    commands: Commands,
    rest: Arc<DiscordRest>,
    probe: Option<Arc<IoProbe>>,
    id: String,
) -> Result<()> {
    let Some(invocation) = commands.store.pending_dm(id).await.context(JournalError)? else {
        return Ok(());
    };
    let channel = invocation
        .channel_id
        .clone()
        .context("missing DM channel")?;
    let reference = invocation
        .id
        .strip_prefix("dm:")
        .context("missing DM message id")?
        .to_owned();
    let request = CommandRequest {
        invocation,
        scope: None,
        channel_kind: ChannelKind::Dm,
        manage_channels: false,
        bot_view: false,
        bot_send: false,
        bot_history: false,
        member_view: false,
        member_history: false,
        hours: None,
    };
    if let Some(reply) = commands.execute(&request).await?.reply {
        let sent = if let Some(probe) = probe {
            probe
                .sends
                .lock()
                .expect("io probe")
                .push((channel, reference, reply));
            Ok(())
        } else {
            rest.send(&channel, &reference, &reply).await.map(|_| ())
        };
        let status = match sent {
            Ok(()) => "sent",
            Err(e) if e.is::<DeliveryRejected>() || e.is::<RateLimited>() => "failed",
            Err(_) => "unknown",
        };
        commands.reply_status(request.invocation.id, status).await?;
    }
    Ok(())
}

async fn edit_interaction(
    rest: &DiscordRest,
    probe: Option<&IoProbe>,
    application: &str,
    token: &str,
    reply: &str,
) -> Result<()> {
    if let Some(probe) = probe {
        probe.edits.lock().expect("io probe").push((
            application.into(),
            token.into(),
            reply.into(),
        ));
        return Ok(());
    }
    rest.interaction_edit(application, token, reply).await
}

pub async fn run(config: Config) -> Result<()> {
    let config = Arc::new(config);
    let stop = RunStop::default();
    let mut app = Dispatcher::new(config.clone(), stop.clone()).await?;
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
        Ok::<(), anyhow::Error>(())
    });
    let result = tokio::select! {
        r = async {
            app.schedule_recovered().await?;
            gateway_loop(&config, &mut app).await
        } => r,
        r = &mut signals => r,
    };
    stop.token.cancel();
    let shutdown = app.shutdown().await;
    if shutdown.is_err() {
        report("journal_shutdown_flush_failed");
    }
    stop.finish(result.and(shutdown))
}
fn resume_after_close(code: u16) -> Result<bool> {
    ensure!(
        ![4004, 4010, 4011, 4013, 4014].contains(&code),
        "Discord authentication/intents/sharding rejected"
    );
    Ok(![4007, 4009].contains(&code))
}

fn hello_interval(message: WsMessage) -> Option<u64> {
    let json: Value = serde_json::from_str(message.to_text().ok()?).ok()?;
    let interval = json["d"]["heartbeat_interval"].as_u64()?;
    (json["op"] == 10 && (1000..=120000).contains(&interval)).then_some(interval)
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
    while !app.stop.token.is_cancelled() {
        if session.is_none() {
            if tokio::time::Instant::now() >= reset {
                remaining = total;
                reset = tokio::time::Instant::now() + Duration::from_millis(reset_after);
            }
            if remaining == 0 {
                tokio::select! {_=app.stop.token.cancelled()=>break,_=tokio::time::sleep_until(reset)=>{}};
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
                tokio::select! {_=app.stop.token.cancelled()=>break,_=tokio::time::sleep(Duration::from_secs(backoff))=>{}}
                backoff = (backoff * 2).min(30);
                continue;
            }
        };
        let hello = tokio::select! {
            _ = app.stop.token.cancelled() => break,
            result = tokio::time::timeout(Duration::from_secs(10), socket.next()) => {
                result.ok().flatten().and_then(|frame| frame.ok())
            }
        };
        let interval = match hello {
            Some(WsMessage::Close(Some(frame))) => {
                if !resume_after_close(u16::from(frame.code))? {
                    session = None;
                    sequence = None;
                    url = initial.clone();
                }
                None
            }
            Some(message) => hello_interval(message),
            None => None,
        };
        let Some(interval) = interval else {
            report("gateway_hello_failed");
            tokio::select! {
                _ = app.stop.token.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_secs(backoff)) => {}
            }
            backoff = (backoff * 2).min(30);
            continue;
        };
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
                _=app.stop.token.cancelled()=>{let _=socket.close(None).await;return Ok(());},
                _=heartbeat.tick()=>{if !acknowledged{report("gateway_heartbeat_timeout");break;}acknowledged=false;if socket.send(WsMessage::Text(json!({"op":1,"d":sequence}).to_string())).await.is_err(){break;}},
                item=socket.next()=>{
                    let Some(Ok(message))=item else{break};
                    match message {
                        WsMessage::Ping(v)=>{if socket.send(WsMessage::Pong(v)).await.is_err(){break;}continue;},
                        WsMessage::Close(frame) => {
                            if let Some(frame) = frame
                                && !resume_after_close(u16::from(frame.code))?
                            {
                                session = None;
                                sequence = None;
                                url = initial.clone();
                            }
                            break;
                        }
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
        tokio::select! {_=app.stop.token.cancelled()=>break,_=tokio::time::sleep(Duration::from_secs(backoff))=>{}}
        backoff = (backoff * 2).min(30);
    }
    Ok(())
}
