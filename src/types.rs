use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const TEMPORARY_ERROR: &str = "聊天暫時無法使用，請稍後再試。";
pub const THINKING: &str = "Thinking";
pub const REFUSAL: &str = "這個話題涉及兒少性化內容，我無法回應。請更換話題。";
pub const BUSY: &str = "目前訊息太多，請稍後再試。";
pub fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
pub fn cut(text: &str, n: usize) -> String {
    text.chars().take(n).collect()
}
pub fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}
pub fn cut_utf16(text: &str, n: usize) -> String {
    let mut used = 0;
    text.chars()
        .take_while(|c| {
            used += c.len_utf16();
            used <= n
        })
        .collect()
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Scope {
    pub guild_id: String,
    pub channel_id: String,
    pub adult: bool,
    pub observed_at: i64,
    #[serde(default)]
    pub epoch: i64,
    #[serde(default)]
    pub history_after: Option<i64>,
    #[serde(default)]
    pub installed_at: Option<i64>,
}
impl Scope {
    pub fn key(&self) -> String {
        format!("channel:{}:{}", self.guild_id, self.channel_id)
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Attachment {
    pub id: String,
    pub filename: String,
    pub url: String,
    pub content_type: Option<String>,
    pub bytes: u64,
    pub width: Option<u32>,
    pub height: Option<u32>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: String,
    pub author_id: String,
    pub author: String,
    pub role: String,
    #[serde(default)]
    pub is_bot: bool,
    pub text: String,
    pub created_at: i64,
    pub reference_id: Option<String>,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default)]
    pub ocr: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Trigger {
    Mention,
    Reply,
    Installed,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Turn {
    pub id: String,
    pub scope: Scope,
    pub message: Message,
    pub trigger: Trigger,
    pub state: String,
    pub reply: Option<String>,
    pub thinking_id: Option<String>,
    pub thinking_started_at: Option<i64>,
    pub send_started_at: Option<i64>,
    pub send_attempts: usize,
    #[serde(default)]
    pub peer_pending: bool,
}
impl Turn {
    pub fn automatic(&self) -> bool {
        self.trigger == Trigger::Installed || self.message.is_bot
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Audit {
    pub stage: String,
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    pub data: Value,
}
impl Audit {
    pub fn new(stage: &str, outcome: &str, data: Value) -> Self {
        Self {
            stage: stage.into(),
            outcome: outcome.into(),
            route_id: None,
            requested_model: None,
            endpoint: None,
            data,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandInvocation {
    pub id: String,
    pub guild_id: Option<String>,
    pub channel_id: Option<String>,
    pub actor_id: String,
    pub nickname: String,
    pub command_name: String,
    pub occurred_at: i64,
    pub input_text: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommandResult {
    pub outcome: String,
    pub code: String,
    pub reply: Option<String>,
    /// Delivered separately; never copied to the command journal or database.
    #[serde(skip)]
    pub public: Option<String>,
    pub changed: Option<bool>,
    pub enabled: Option<bool>,
}
impl CommandResult {
    pub fn new(outcome: &str, code: &str, reply: &str) -> Self {
        Self {
            outcome: outcome.into(),
            code: code.into(),
            reply: Some(reply.into()),
            public: None,
            changed: None,
            enabled: None,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Entry {
    Channel {
        scope: Scope,
    },
    Incoming {
        turn: Turn,
        eligible: bool,
        installed: bool,
        peer_final: bool,
        reference_failed: bool,
    },
    Audit {
        id: String,
        command: bool,
        event: Audit,
    },
    Thinking {
        id: String,
        outcome: String,
        message_id: Option<String>,
    },
    Finish {
        id: String,
        outcome: String,
        reply: Option<String>,
        reason: Option<String>,
    },
    Delivery {
        id: String,
        outcome: String,
        message: Option<Message>,
        reason: Option<String>,
    },
    CommandReceived {
        invocation: CommandInvocation,
    },
    DmQueued {
        invocation: CommandInvocation,
    },
    CommandResult {
        id: String,
        result: CommandResult,
    },
    CommandReply {
        id: String,
        status: String,
    },
}
