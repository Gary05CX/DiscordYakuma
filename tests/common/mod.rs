#![allow(dead_code)]
use anyhow::{Result, ensure};
use async_trait::async_trait;
use discord_yakuma::{
    config::{Config, ConversationLimits, Database, FileConfig, Peers},
    context::ConversationContext,
    discord::Gateway,
    journal::{AuditSink, Journal},
    model::{Embeddings, LanguageModel, ScopeGuard, Shape},
    store::Store,
    types::*,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

pub const BOT: &str = "222000000000000001";
pub const USER: &str = "222000000000000002";
pub const OTHER: &str = "222000000000000003";
pub const PEER: &str = "222000000000000004";
pub fn scope(channel: &str) -> Scope {
    Scope {
        guild_id: "333000000000000001".into(),
        channel_id: channel.into(),
        adult: false,
        observed_at: now() - 1000,
        epoch: 0,
        history_after: None,
        installed_at: None,
    }
}
pub fn message(id: &str, text: &str) -> Message {
    Message {
        id: id.into(),
        author_id: USER.into(),
        author: "小明".into(),
        role: "user".into(),
        is_bot: false,
        text: text.into(),
        created_at: now() - 500,
        reference_id: None,
        attachments: vec![],
        ocr: None,
    }
}
pub fn turn(id: &str, channel: &str) -> Turn {
    Turn {
        id: id.into(),
        scope: scope(channel),
        message: message(id, "這個功能要怎麼用？"),
        trigger: Trigger::Mention,
        state: "queued".into(),
        reply: None,
        thinking_id: None,
        thinking_started_at: None,
        send_started_at: None,
        send_attempts: 0,
        peer_pending: false,
    }
}
pub fn config() -> Config {
    Config::from_env(
        &HashMap::from([
            (
                "DISCORD_TOKEN".into(),
                "fixture-discord-not-a-credential".into(),
            ),
            ("XAI_API_KEY".into(), "fixture-xai-not-a-credential".into()),
        ]),
        FileConfig::default(),
    )
    .expect("fixture config")
}
pub fn peers() -> Peers {
    Peers {
        ids: [PEER.into()].into(),
        max_turns_per_human: 1,
        cooldown_seconds: 60,
        human_window_seconds: 120,
    }
}
pub fn tempdir() -> tempfile::TempDir {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("target/test-tmp");
    std::fs::create_dir_all(&root).unwrap();
    tempfile::tempdir_in(root).unwrap()
}
pub async fn store() -> (tempfile::TempDir, Store, Journal) {
    let dir = tempdir();
    let store = Store::open(Database::Duckdb(dir.path().join("yakuma.duckdb")))
        .await
        .unwrap();
    let journal = Journal::open(dir.path().join("inbox"), store.clone())
        .await
        .unwrap();
    (dir, store, journal)
}
#[derive(Default)]
pub struct AuditLog(pub Mutex<Vec<Audit>>);
#[async_trait]
impl AuditSink for AuditLog {
    async fn record(&self, event: Audit) -> Result<()> {
        self.0.lock().unwrap().push(event);
        Ok(())
    }
}
pub struct Scripted {
    pub replies: Mutex<VecDeque<(String, Value)>>,
    pub calls: Mutex<Vec<(String, String, Value)>>,
}
impl Scripted {
    pub fn new(replies: Vec<(&str, Value)>) -> Self {
        Self {
            replies: Mutex::new(replies.into_iter().map(|(s, v)| (s.into(), v)).collect()),
            calls: Mutex::new(vec![]),
        }
    }
}
#[async_trait]
impl LanguageModel for Scripted {
    async fn json(
        &self,
        stage: &str,
        system: &str,
        input: &Value,
        shape: Shape,
        _audit: &dyn AuditSink,
        guard: &dyn ScopeGuard,
    ) -> Result<Value> {
        guard.check().await?;
        self.calls
            .lock()
            .unwrap()
            .push((stage.into(), system.into(), input.clone()));
        let (expected, value) = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("script exhausted");
        ensure!(
            stage == expected,
            "wrong stage expected {expected} got {stage}"
        );
        ensure!(shape.valid(&value), "invalid scripted shape");
        Ok(value)
    }
}
#[derive(Default)]
pub struct FakeEmbeddings {
    pub calls: AtomicUsize,
    pub fail: bool,
}
#[async_trait]
impl Embeddings for FakeEmbeddings {
    fn key(&self) -> &str {
        "fixture-embedding"
    }
    async fn encode(&self, texts: &[String], _audit: &dyn AuditSink) -> Result<Vec<Vec<f64>>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            return Err(discord_yakuma::model::ModelError {
                stage: "embedding".into(),
                failover: None,
                retryable: false,
                retry_after: std::time::Duration::ZERO,
            }
            .into());
        }
        Ok(texts.iter().map(|_| vec![1.0, 0.0]).collect())
    }
}
#[derive(Default)]
pub struct FakeDiscord {
    pub scopes: Mutex<HashMap<String, Scope>>,
    pub history: Mutex<HashMap<String, Vec<Message>>>,
    pub history_calls: AtomicUsize,
    pub messages: Mutex<HashMap<String, Message>>,
    pub sends: AtomicUsize,
    pub edits: AtomicUsize,
    pub reject_send: bool,
    pub unknown_send: bool,
    pub limit_first_edit: bool,
    pub next: AtomicUsize,
}
impl FakeDiscord {
    pub fn with_scope(s: Scope) -> Self {
        Self {
            scopes: Mutex::new(HashMap::from([(s.channel_id.clone(), s)])),
            ..Self::default()
        }
    }
}
#[async_trait]
impl Gateway for FakeDiscord {
    fn bot_id(&self) -> &str {
        BOT
    }
    async fn inspect(&self, s: &Scope) -> Result<Option<Scope>> {
        Ok(self.scopes.lock().unwrap().get(&s.channel_id).cloned())
    }
    async fn history(&self, channel: &str, _before: &str, _limit: usize) -> Result<Vec<Message>> {
        self.history_calls.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .history
            .lock()
            .unwrap()
            .get(channel)
            .cloned()
            .unwrap_or_default())
    }
    async fn history_page(&self, channel: &str, before: &str, limit: usize) -> Result<Vec<Value>> {
        self.history_calls.fetch_add(1, Ordering::SeqCst);
        let mut messages = self
            .history
            .lock()
            .unwrap()
            .get(channel)
            .cloned()
            .unwrap_or_default();
        messages.sort_by_key(|m| std::cmp::Reverse(m.created_at));
        Ok(messages.into_iter().filter(|m| discord_yakuma::store::snowflake_lt(&m.id, before)).take(limit).map(|m| json!({
            "id":m.id,"content":m.text,"type":0,"author":{"id":m.author_id,"global_name":m.author,"bot":m.is_bot},
            "timestamp":chrono::DateTime::from_timestamp_millis(m.created_at).unwrap().to_rfc3339(),
            "message_reference":{"message_id":m.reference_id},"attachments":[]
        })).collect())
    }
    async fn send(&self, _channel: &str, reference: &str, text: &str) -> Result<Message> {
        self.sends.fetch_add(1, Ordering::SeqCst);
        if self.reject_send {
            return Err(discord_yakuma::discord::DeliveryRejected { code: 403 }.into());
        }
        if self.unknown_send {
            anyhow::bail!("mock_network_failure");
        }
        let mut m = message(
            &format!("9{:017}", self.next.fetch_add(1, Ordering::SeqCst)),
            text,
        );
        m.author_id = BOT.into();
        m.role = "assistant".into();
        m.is_bot = true;
        m.reference_id = Some(reference.into());
        self.messages
            .lock()
            .unwrap()
            .insert(m.id.clone(), m.clone());
        Ok(m)
    }
    async fn edit(&self, _channel: &str, id: &str, text: &str) -> Result<Message> {
        let attempt = self.edits.fetch_add(1, Ordering::SeqCst);
        if self.limit_first_edit && attempt == 0 {
            return Err(discord_yakuma::discord::RateLimited {
                retry_after: Some(std::time::Duration::from_secs(8)),
            }
            .into());
        }
        let mut map = self.messages.lock().unwrap();
        let m = map.get_mut(id).expect("message to edit");
        m.text = text.into();
        Ok(m.clone())
    }
    async fn find_thinking(
        &self,
        _channel: &str,
        reference: &str,
        _started: i64,
    ) -> Result<Option<String>> {
        Ok(self
            .messages
            .lock()
            .unwrap()
            .values()
            .find(|m| m.text == THINKING && m.reference_id.as_deref() == Some(reference))
            .map(|m| m.id.clone()))
    }
    async fn discard_thinking(&self, _channel: &str, id: &str) -> Result<bool> {
        let mut messages = self.messages.lock().unwrap();
        if messages.get(id).is_some_and(|m| m.text == THINKING) {
            messages.remove(id);
            Ok(true)
        } else {
            Ok(false)
        }
    }
}
pub fn context(
    store: Store,
    discord: Arc<dyn Gateway>,
    embedder: Option<Arc<dyn Embeddings>>,
) -> ConversationContext {
    ConversationContext {
        store,
        discord,
        embedder,
        image_reader: None,
        min_similarity: 0.7,
        limits: ConversationLimits::default(),
    }
}
pub fn input(t: &Turn) -> Value {
    json!({"self":{"id":BOT},"conversation":t.scope.key(),"current":discord_yakuma::context::context_message(&t.message,BOT,true),"history":[]})
}
