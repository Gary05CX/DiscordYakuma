//! Discord REST adapter with no automatic writes/retries. All delivery retries are in app.rs.
use crate::{
    model::{bounded_body, client},
    types::*,
};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use reqwest::Method;
use serde_json::{Value, json};
use std::{collections::HashSet, sync::Arc, time::Duration};
#[async_trait]
pub trait Gateway: Send + Sync {
    fn bot_id(&self) -> &str;
    async fn inspect(&self, scope: &Scope) -> Result<Option<Scope>>;
    async fn history(&self, channel: &str, before: &str, limit: usize) -> Result<Vec<Message>>;
    /// Unfiltered REST page, newest first. Catch-up owns pagination and 429 retries.
    async fn history_page(&self, channel: &str, before: &str, limit: usize) -> Result<Vec<Value>>;
    async fn send(&self, channel: &str, reference: &str, text: &str) -> Result<Message>;
    async fn edit(&self, channel: &str, id: &str, text: &str) -> Result<Message>;
    async fn find_thinking(
        &self,
        channel: &str,
        reference: &str,
        started: i64,
    ) -> Result<Option<String>>;
    async fn discard_thinking(&self, channel: &str, id: &str) -> Result<bool>;
}
#[derive(Debug)]
pub struct DeliveryRejected {
    pub code: u16,
}
impl std::fmt::Display for DeliveryRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "discord_rejected_{}", self.code)
    }
}
impl std::error::Error for DeliveryRejected {}
pub(crate) const MAX_RATE_LIMIT_WAIT: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub struct RateLimited {
    pub retry_after: Option<Duration>,
}
impl std::fmt::Display for RateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("discord_rate_limited")
    }
}
impl std::error::Error for RateLimited {}

impl RateLimited {
    pub(crate) fn short_delay(&self) -> Option<Duration> {
        self.retry_after
            .filter(|delay| *delay <= MAX_RATE_LIMIT_WAIT)
    }
}
#[derive(Clone)]
pub struct DiscordRest {
    token: Arc<String>,
    bot_id: String,
    peers: HashSet<String>,
    client: reqwest::Client,
}
impl DiscordRest {
    pub fn new(token: String, bot_id: String, peers: HashSet<String>) -> Result<Self> {
        Ok(Self {
            token: Arc::new(token),
            bot_id,
            peers,
            client: client()?,
        })
    }
    pub async fn request(&self, method: Method, path: &str, body: Option<&Value>) -> Result<Value> {
        let result = self.request_once(method.clone(), path, body).await;
        if method == Method::GET
            && let Err(error) = &result
            && let Some(delay) = error
                .downcast_ref::<RateLimited>()
                .and_then(RateLimited::short_delay)
        {
            tokio::time::sleep(delay).await;
            return self.request_once(method, path, body).await;
        }
        result
    }

    async fn request_once(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value> {
        ensure!(
            path.starts_with('/') && !path.starts_with("//"),
            "invalid Discord route"
        );
        let mut req = self
            .client
            .request(method, format!("https://discord.com/api/v10{path}"))
            .header("authorization", format!("Bot {}", self.token))
            .header(
                "user-agent",
                "DiscordBot (https://github.com/Gary05CX/DiscordYakuma, 0.1.0)",
            )
            .timeout(Duration::from_secs(10));
        if let Some(body) = body {
            req = req.json(body);
        }
        let res = req
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("discord_transport_failure"))?;
        let status = res.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let header = res
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.trim().parse::<f64>().ok())
                .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok());
            let retry_after = match header {
                Some(delay) => Some(delay),
                None => bounded_body(res, 8192)
                    .await
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                    .and_then(|body| body["retry_after"].as_f64())
                    .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok()),
            };
            return Err(RateLimited { retry_after }.into());
        }
        if status.is_client_error() {
            return Err(DeliveryRejected {
                code: status.as_u16(),
            }
            .into());
        }
        ensure!(status.is_success(), "discord_server_failure");
        if status.as_u16() == 204 {
            return Ok(Value::Null);
        }
        serde_json::from_slice(
            &bounded_body(res, 8 * 1024 * 1024)
                .await
                .map_err(|_| anyhow::anyhow!("discord_body_failure"))?,
        )
        .map_err(|_| anyhow::anyhow!("discord_invalid_json"))
    }
    pub async fn channel(&self, id: &str) -> Result<Value> {
        self.request(Method::GET, &format!("/channels/{id}"), None)
            .await
    }
    pub async fn reference_author(&self, channel: &str, id: &str) -> Result<String> {
        let m = self
            .request(
                Method::GET,
                &format!("/channels/{channel}/messages/{id}"),
                None,
            )
            .await?;
        Ok(m["author"]["id"]
            .as_str()
            .context("reference author")?
            .into())
    }
    pub async fn permissions(&self, channel: &Value) -> Result<u64> {
        let guild = channel["guild_id"].as_str().context("guild required")?;
        let roles = self
            .request(Method::GET, &format!("/guilds/{guild}/roles"), None)
            .await?;
        let member = self
            .request(
                Method::GET,
                &format!("/guilds/{guild}/members/{}", self.bot_id),
                None,
            )
            .await?;
        Ok(channel_permissions(
            guild,
            &self.bot_id,
            &roles,
            &member,
            channel,
        ))
    }
    pub async fn interaction_defer(&self, id: &str, token: &str, private: bool) -> Result<()> {
        self.request(
            Method::POST,
            &format!("/interactions/{id}/{token}/callback"),
            Some(&json!({"type":5,"data":{"flags":if private{64}else{0}}})),
        )
        .await?;
        Ok(())
    }
    pub async fn interaction_edit(&self, application: &str, token: &str, text: &str) -> Result<()> {
        let path = format!("/webhooks/{application}/{token}/messages/@original");
        let body = json!({"content":text,"allowed_mentions":{"parse":[],"replied_user":false}});
        let mut result = self.request(Method::PATCH, &path, Some(&body)).await;
        if let Err(error) = &result
            && let Some(delay) = error
                .downcast_ref::<RateLimited>()
                .and_then(RateLimited::short_delay)
        {
            tokio::time::sleep(delay).await;
            result = self.request(Method::PATCH, &path, Some(&body)).await;
        }
        result?;
        Ok(())
    }
    pub async fn interaction_reply(
        &self,
        id: &str,
        token: &str,
        text: &str,
        private: bool,
    ) -> Result<()> {
        self.request(Method::POST,&format!("/interactions/{id}/{token}/callback"),Some(&json!({"type":4,"data":{"content":text,"flags":if private{64}else{0},"allowed_mentions":{"parse":[],"replied_user":false}}}))).await?;
        Ok(())
    }
}
pub fn observation(v: &Value) -> Option<Scope> {
    if v["type"].as_u64() != Some(0) {
        return None;
    }
    Some(Scope {
        guild_id: v["guild_id"].as_str()?.into(),
        channel_id: v["id"].as_str()?.into(),
        adult: v["nsfw"].as_bool().unwrap_or(false),
        observed_at: now(),
        epoch: 0,
        history_after: None,
        installed_at: None,
    })
}
pub fn history_eligible(v: &Value, bot: &str, peers: &HashSet<String>) -> bool {
    v["webhook_id"].is_null()
        && matches!(v["type"].as_u64(), Some(0 | 19))
        && (!v["author"]["bot"].as_bool().unwrap_or(false)
            || v["author"]["id"] == bot
            || v["author"]["id"]
                .as_str()
                .is_some_and(|id| peers.contains(id)))
        && v["content"] != THINKING
}
pub fn snapshot(v: &Value, bot: &str) -> Result<Message> {
    let author = &v["author"];
    let id = author["id"].as_str().context("message author")?;
    let author_name = v["member"]["nick"]
        .as_str()
        .or_else(|| author["global_name"].as_str())
        .or_else(|| author["username"].as_str())
        .unwrap_or("使用者");
    Ok(Message {
        id: v["id"].as_str().context("message id")?.into(),
        author_id: id.into(),
        author: author_name.into(),
        role: if id == bot { "assistant" } else { "user" }.into(),
        is_bot: author["bot"].as_bool().unwrap_or(false),
        text: v["content"].as_str().unwrap_or("").into(),
        created_at: v["timestamp"]
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.timestamp_millis())
            .unwrap_or_else(now),
        reference_id: v["message_reference"]["message_id"]
            .as_str()
            .map(str::to_owned),
        attachments: v["attachments"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|a| Attachment {
                id: a["id"].as_str().unwrap_or("").into(),
                filename: a["filename"].as_str().unwrap_or("").into(),
                url: a["url"].as_str().unwrap_or("").into(),
                content_type: a["content_type"].as_str().map(str::to_owned),
                bytes: a["size"].as_u64().unwrap_or(0),
                width: a["width"].as_u64().map(|v| v as u32),
                height: a["height"].as_u64().map(|v| v as u32),
            })
            .collect(),
        ocr: None,
    })
}
pub fn channel_permissions(
    guild: &str,
    bot: &str,
    roles: &Value,
    member: &Value,
    channel: &Value,
) -> u64 {
    let role_ids: HashSet<_> = member["roles"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let bits = |v: &Value| {
        v.as_str()
            .and_then(|v| v.parse::<u64>().ok())
            .or_else(|| v.as_u64())
            .unwrap_or(0)
    };
    let mut permissions = 0;
    for role in roles.as_array().into_iter().flatten() {
        let id = role["id"].as_str().unwrap_or("");
        if id == guild || role_ids.contains(id) {
            permissions |= bits(&role["permissions"]);
        }
    }
    if permissions & 8 != 0 {
        return u64::MAX;
    }
    let overwrites = channel["permission_overwrites"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    for o in &overwrites {
        if o["id"] == guild {
            permissions = (permissions & !bits(&o["deny"])) | bits(&o["allow"]);
        }
    }
    let mut deny = 0;
    let mut allow = 0;
    for o in &overwrites {
        if o["type"] == 0 && o["id"].as_str().is_some_and(|id| role_ids.contains(id)) {
            deny |= bits(&o["deny"]);
            allow |= bits(&o["allow"]);
        }
    }
    permissions = (permissions & !deny) | allow;
    for o in &overwrites {
        if o["type"] == 1 && o["id"] == bot {
            permissions = (permissions & !bits(&o["deny"])) | bits(&o["allow"]);
        }
    }
    permissions
}
#[async_trait]
impl Gateway for DiscordRest {
    fn bot_id(&self) -> &str {
        &self.bot_id
    }
    async fn inspect(&self, s: &Scope) -> Result<Option<Scope>> {
        let v = self.channel(&s.channel_id).await?;
        let Some(o) = observation(&v) else {
            return Ok(None);
        };
        if o.guild_id != s.guild_id || self.permissions(&v).await? & 1024 == 0 {
            return Ok(None);
        }
        Ok(Some(o))
    }
    async fn history(&self, channel: &str, before: &str, limit: usize) -> Result<Vec<Message>> {
        let raw = self
            .request(
                Method::GET,
                &format!(
                    "/channels/{channel}/messages?before={before}&limit={}",
                    limit.min(100)
                ),
                None,
            )
            .await?;
        Ok(raw
            .as_array()
            .context("Discord history")?
            .iter()
            .filter(|v| history_eligible(v, &self.bot_id, &self.peers))
            .filter_map(|v| snapshot(v, &self.bot_id).ok())
            .collect())
    }
    async fn history_page(&self, channel: &str, before: &str, limit: usize) -> Result<Vec<Value>> {
        let raw = self
            .request_once(
                Method::GET,
                &format!(
                    "/channels/{channel}/messages?before={before}&limit={}",
                    limit.min(100)
                ),
                None,
            )
            .await?;
        Ok(raw.as_array().context("Discord history")?.clone())
    }
    async fn send(&self, channel: &str, reference: &str, text: &str) -> Result<Message> {
        let raw=self.request(Method::POST,&format!("/channels/{channel}/messages"),Some(&json!({"content":text,"nonce":reference,"enforce_nonce":true,"message_reference":{"message_id":reference,"fail_if_not_exists":true},"allowed_mentions":{"parse":[],"replied_user":false},"flags":4}))).await?;
        snapshot(&raw, &self.bot_id)
    }
    async fn edit(&self, channel: &str, id: &str, text: &str) -> Result<Message> {
        let raw = self
            .request(
                Method::PATCH,
                &format!("/channels/{channel}/messages/{id}"),
                Some(&json!({"content":text,"allowed_mentions":{"parse":[],"replied_user":false}})),
            )
            .await?;
        snapshot(&raw, &self.bot_id)
    }
    async fn find_thinking(
        &self,
        channel: &str,
        reference: &str,
        started: i64,
    ) -> Result<Option<String>> {
        let after = (started.saturating_sub(5000).saturating_sub(1420070400000) as u64) << 22;
        let raw = self
            .request(
                Method::GET,
                &format!("/channels/{channel}/messages?after={after}&limit=100"),
                None,
            )
            .await?;
        Ok(raw
            .as_array()
            .into_iter()
            .flatten()
            .find(|v| {
                v["author"]["id"] == self.bot_id
                    && v["content"] == THINKING
                    && v["edited_timestamp"].is_null()
                    && v["message_reference"]["message_id"] == reference
            })
            .and_then(|v| v["id"].as_str())
            .map(str::to_owned))
    }
    async fn discard_thinking(&self, channel: &str, id: &str) -> Result<bool> {
        let raw = match self
            .request(
                Method::GET,
                &format!("/channels/{channel}/messages/{id}"),
                None,
            )
            .await
        {
            Ok(v) => v,
            Err(e)
                if e.downcast_ref::<DeliveryRejected>()
                    .is_some_and(|e| e.code == 404) =>
            {
                return Ok(false);
            }
            Err(e) => return Err(e),
        };
        if raw["author"]["id"] != self.bot_id
            || raw["content"] != THINKING
            || !raw["edited_timestamp"].is_null()
        {
            return Ok(false);
        }
        self.request(
            Method::DELETE,
            &format!("/channels/{channel}/messages/{id}"),
            None,
        )
        .await?;
        Ok(true)
    }
}
