use crate::{
    config::{Failover, Route},
    journal::AuditSink,
    store::valid_vector,
    types::Audit,
};
use anyhow::{Result, ensure};
use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

#[async_trait]
pub trait ScopeGuard: Send + Sync {
    async fn check(&self) -> Result<()>;
}
pub struct NoScope;
#[async_trait]
impl ScopeGuard for NoScope {
    async fn check(&self) -> Result<()> {
        Ok(())
    }
}
#[derive(Clone, Copy, Debug)]
pub enum Shape {
    Decision,
    Catchup { messages: usize },
    Verdict,
    Public,
    Answer,
    Sourced,
    Draft { memory: bool, search: bool },
}
impl Shape {
    pub fn valid(self, v: &Value) -> bool {
        let Some(o) = v.as_object() else { return false };
        let text = |k: &str, min: usize, max: usize| {
            o.get(k).and_then(Value::as_str).is_some_and(|s| {
                let n = s.encode_utf16().count();
                (min..=max).contains(&n)
            })
        };
        let keys = |allowed: &[&str]| o.keys().all(|k| allowed.contains(&k.as_str()));
        match self {
            Self::Catchup { messages } => crate::catchup::validate_catchup(v, messages),
            Self::Decision => {
                o.len() == 2
                    && keys(&["action", "reason"])
                    && matches!(v["action"].as_str(), Some("reply" | "skip"))
                    && text("reason", 0, 200)
            }
            Self::Verdict => {
                keys(&["verdict", "reason"])
                    && matches!(v["verdict"].as_str(), Some("allow" | "reject"))
                    && (!o.contains_key("reason") || text("reason", 1, 200))
            }
            Self::Public => o.len() == 1 && v["public"].is_boolean(),
            Self::Answer => o.len() == 1 && text("final_text", 1, 12000),
            Self::Sourced => {
                keys(&["final_text", "source_indices"])
                    && text("final_text", 1, 12000)
                    && (!o.contains_key("source_indices")
                        || v["source_indices"].as_array().is_some_and(|a| {
                            a.len() <= 5 && a.iter().all(|v| v.as_i64().is_some())
                        }))
            }
            Self::Draft { memory, search } => {
                o.len() == 1
                    && (text("final_text", 1, 12000)
                        || memory
                            && text("memory_query", 1, 240)
                            && !v["memory_query"].as_str().unwrap_or("").trim().is_empty()
                        || search && text("search_query", 1, 160))
            }
        }
    }
}
#[async_trait]
pub trait LanguageModel: Send + Sync {
    async fn json(
        &self,
        stage: &str,
        system: &str,
        input: &Value,
        shape: Shape,
        audit: &dyn AuditSink,
        guard: &dyn ScopeGuard,
    ) -> Result<Value>;
}
#[derive(Debug)]
pub struct ModelError {
    pub stage: String,
    pub failover: Option<&'static str>,
    pub retryable: bool,
    pub retry_after: Duration,
}
impl std::fmt::Display for ModelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.stage)
    }
}
impl std::error::Error for ModelError {}
impl ModelError {
    fn format(stage: &str) -> Self {
        Self {
            stage: stage.into(),
            failover: Some("format"),
            retryable: false,
            retry_after: Duration::ZERO,
        }
    }
}
struct ModelRoute {
    config: Route,
    available: Mutex<Option<(Instant, &'static str)>>,
}
pub struct XaiModel {
    routes: Vec<ModelRoute>,
    policy: Failover,
    client: reqwest::Client,
}
pub fn client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .build()?)
}
impl XaiModel {
    pub fn new(routes: Vec<Route>, policy: Failover) -> Result<Self> {
        ensure!(!routes.is_empty(), "at least one route required");
        Ok(Self {
            routes: routes
                .into_iter()
                .map(|config| ModelRoute {
                    config,
                    available: Mutex::new(None),
                })
                .collect(),
            policy,
            client: client()?,
        })
    }
    #[allow(clippy::too_many_arguments)]
    async fn route_json(
        &self,
        r: &Route,
        stage: &str,
        system: &str,
        input: &Value,
        shape: Shape,
        audit: &dyn AuditSink,
        guard: &dyn ScopeGuard,
    ) -> Result<Value> {
        let t = &r.tuning;
        let (mut effort, tokens, timeout) = match stage {
            "decide" | "search_gate" => (
                t.control_effort.clone(),
                t.control_max_tokens.unwrap_or(1024),
                t.request_timeout_ms.unwrap_or(90000).min(30000),
            ),
            "filter_input" | "filter_output" => (
                t.review_effort.clone(),
                t.review_max_tokens.unwrap_or(2048),
                t.request_timeout_ms.unwrap_or(90000).min(60000),
            ),
            _ => (
                t.effort.clone(),
                t.max_output_tokens.unwrap_or(4096),
                t.request_timeout_ms.unwrap_or(90000),
            ),
        };
        let mut format_retry = false;
        for attempt in 1..=t.max_attempts.unwrap_or(2).clamp(1, 2) {
            guard.check().await?;
            let hint = if format_retry {
                "\n上次格式無效。重新輸出簡短完整 JSON，reason 最多60字。物件結束立即停止；不要 Markdown 或思考。"
            } else {
                ""
            };
            let mut payload = json!({"model":r.model,"input":[{"role":"system","content":format!("{system}{hint}")},{"role":"user","content":serde_json::to_string(input)?}],"stream":false,"store":false,"max_output_tokens":tokens});
            if t.json_mode != Some(false) {
                payload["text"] = json!({"format":{"type":"json_object"}});
            }
            if let Some(e) = effort.as_deref().filter(|e| *e != "provider") {
                // Grok4.7 cannot disable reasoning; low is its documented minimum.
                payload["reasoning"] = json!({"effort":if e=="none"{"low"}else{e}});
            }
            // Hash, rather than transmit guild/channel IDs in the routing key.
            let identity = json!([input.get("self"), input.get("conversation")]);
            payload["prompt_cache_key"] = json!(format!(
                "yakuma-{:x}",
                Sha256::digest(serde_json::to_vec(&identity)?)
            ));
            route_audit(audit, r, stage, "started", payload.clone()).await?;
            let result = http_json(
                &self.client,
                r,
                "responses",
                &payload,
                Duration::from_millis(timeout),
            )
            .await;
            let raw = match result {
                Ok(raw) => {
                    route_audit(audit, r, stage, "received", raw.clone()).await?;
                    raw
                }
                Err(error) => {
                    route_audit(audit,r,stage,if error.timeout{"timeout"}else{"failed"},json!({"status":error.status,"body":error.body,"requestId":error.request_id,"retryAfterMs":error.retry_after.as_millis()})).await?;
                    let codes = error_codes(&error.body);
                    let policy = codes.iter().any(|s| {
                        [
                            "content_filter",
                            "content_policy_violation",
                            "safety_violation",
                            "policy_violation",
                            "moderation_blocked",
                        ]
                        .contains(&s.as_str())
                    });
                    let quota = error.status == Some(402)
                        || codes.iter().any(|s| {
                            [
                                "insufficient_quota",
                                "insufficient_balance",
                                "insufficient_credits",
                                "credit_balance_too_low",
                                "quota_exceeded",
                                "billing_hard_limit_reached",
                                "billing_not_active",
                            ]
                            .contains(&s.as_str())
                        });
                    let unavailable = matches!(error.status, Some(401 | 404));
                    let transient = error
                        .status
                        .is_none_or(|s| s == 200 || s == 408 || s == 429 || s >= 500);
                    let failure = ModelError {
                        stage: stage.into(),
                        failover: if policy {
                            None
                        } else if quota {
                            Some("quota")
                        } else if unavailable {
                            Some("unavailable")
                        } else if transient {
                            Some("transient")
                        } else {
                            None
                        },
                        retryable: !policy && !quota && transient,
                        retry_after: error.retry_after,
                    };
                    if failure.retryable
                        && attempt < t.max_attempts.unwrap_or(2).clamp(1, 2)
                        && failure.retry_after <= Duration::from_secs(5)
                    {
                        route_audit(audit,r,stage,"retry",json!({"attempt":attempt+1,"reason":"transient_provider_failure","delayMs":failure.retry_after.as_millis()})).await?;
                        tokio::time::sleep(failure.retry_after).await;
                        continue;
                    }
                    return Err(failure.into());
                }
            };
            let status = raw["status"].as_str().unwrap_or("invalid");
            let content = raw["output"]
                .as_array()
                .map(|out| {
                    out.iter()
                        .filter(|o| o["type"] == "message" && o["role"] == "assistant")
                        .flat_map(|o| o["content"].as_array().into_iter().flatten())
                        .filter(|c| c["type"] == "output_text")
                        .filter_map(|c| c["text"].as_str())
                        .collect::<String>()
                })
                .unwrap_or_default();
            let parsed = serde_json::from_str::<Value>(&content)
                .ok()
                .filter(|v| shape.valid(v));
            if status == "completed"
                && let Some(parsed) = parsed
            {
                return Ok(parsed);
            }
            let length = status == "incomplete"
                && raw["incomplete_details"]["reason"] == "max_output_tokens";
            if ["answer", "draft"].contains(&stage)
                && (status == "completed" || length)
                && let Some(object) = leading_object(&content)
                && let Ok(parsed) = serde_json::from_str::<Value>(object)
                && shape.valid(&parsed)
            {
                route_audit(audit,r,stage,"recovered",json!({"attempt":attempt,"reason":"complete_json_object","discardedCharacters":content.len()-object.len()})).await?;
                return Ok(parsed);
            }
            route_audit(audit,r,stage,"invalid",json!({"attempt":attempt,"reason":if length{"output_limit"}else if status!="completed"{"unexpected_finish_reason"}else{"invalid_json_or_schema"},"status":status})).await?;
            if status != "completed" && !length {
                return Err(ModelError {
                    stage: stage.into(),
                    failover: None,
                    retryable: false,
                    retry_after: Duration::ZERO,
                }
                .into());
            }
            if attempt == t.max_attempts.unwrap_or(2).clamp(1, 2) {
                return Err(ModelError::format(stage).into());
            }
            if effort.as_deref().is_some_and(|e| e != "provider") {
                effort = Some("low".into());
            }
            format_retry = true;
            route_audit(
                audit,
                r,
                stage,
                "retry",
                json!({"attempt":attempt+1,"reason":"format","maxTokens":tokens,"effort":effort}),
            )
            .await?;
        }
        Err(ModelError::format(stage).into())
    }
}
#[async_trait]
impl LanguageModel for XaiModel {
    async fn json(
        &self,
        stage: &str,
        system: &str,
        input: &Value,
        shape: Shape,
        audit: &dyn AuditSink,
        guard: &dyn ScopeGuard,
    ) -> Result<Value> {
        let mut last = None;
        for r in &self.routes {
            if self.routes.len() > 1
                && let Some((until, reason)) = *r.available.lock().await
                && until > Instant::now()
            {
                route_audit(
                    audit,
                    &r.config,
                    stage,
                    "provider_skipped",
                    json!({"reason":reason}),
                )
                .await?;
                continue;
            }
            match self
                .route_json(&r.config, stage, system, input, shape, audit, guard)
                .await
            {
                Ok(v) => return Ok(v),
                Err(e) => {
                    let Some(error) = e.downcast_ref::<ModelError>() else {
                        return Err(e);
                    };
                    if self.routes.len() == 1 || error.failover.is_none() {
                        return Err(e);
                    }
                    let reason = error.failover.expect("checked");
                    let cooldown = if reason == "format" {
                        Duration::ZERO
                    } else {
                        Duration::from_secs(if ["quota", "unavailable"].contains(&reason) {
                            self.policy.quota_cooldown_seconds
                        } else {
                            self.policy.failure_cooldown_seconds
                        })
                        .max(error.retry_after)
                    };
                    *r.available.lock().await = Some((Instant::now() + cooldown, reason));
                    route_audit(
                        audit,
                        &r.config,
                        stage,
                        "provider_unavailable",
                        json!({"reason":reason,"cooldownMs":cooldown.as_millis()}),
                    )
                    .await?;
                    last = Some(e);
                }
            }
        }
        Err(last.unwrap_or_else(|| ModelError::format(stage).into()))
    }
}
async fn route_audit(
    audit: &dyn AuditSink,
    r: &Route,
    stage: &str,
    outcome: &str,
    data: Value,
) -> Result<()> {
    let mut e = Audit::new(stage, outcome, data);
    e.route_id = Some(r.id.clone());
    e.requested_model = Some(r.model.clone());
    e.endpoint = Some(r.base_url.clone());
    audit.record(e).await
}
struct HttpError {
    status: Option<u16>,
    body: Value,
    request_id: Option<String>,
    retry_after: Duration,
    timeout: bool,
}
async fn http_json(
    c: &reqwest::Client,
    r: &Route,
    endpoint: &str,
    payload: &Value,
    timeout: Duration,
) -> std::result::Result<Value, HttpError> {
    let mut req = c
        .post(format!("{}/{endpoint}", r.base_url.trim_end_matches('/')))
        .timeout(timeout)
        .json(payload);
    if let Some(key) = &r.api_key {
        req = req.bearer_auth(key);
    }
    let transport = |timeout| HttpError {
        status: None,
        body: Value::Null,
        request_id: None,
        retry_after: Duration::from_millis(250),
        timeout,
    };
    let res = req.send().await.map_err(|e| transport(e.is_timeout()))?;
    let status = res.status().as_u16();
    let request_id = res
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let delay = res
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .map(retry_after)
        .unwrap_or(Duration::from_millis(250));
    let body = bounded_body(res, 16 * 1024 * 1024)
        .await
        .map_err(|_| transport(false))?;
    let parsed = serde_json::from_slice::<Value>(&body);
    match parsed {
        Ok(v) if (200..300).contains(&status) && v.get("error").is_none_or(Value::is_null) => Ok(v),
        other => Err(HttpError {
            status: Some(status),
            body: other.unwrap_or_else(|_| json!(String::from_utf8_lossy(&body))),
            request_id,
            retry_after: delay,
            timeout: false,
        }),
    }
}
pub async fn bounded_body(res: reqwest::Response, max: usize) -> Result<Vec<u8>> {
    use futures_util::StreamExt;
    ensure!(
        res.content_length().is_none_or(|n| n <= max as u64),
        "response too large"
    );
    let mut bytes = Vec::new();
    let mut stream = res.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let c = chunk?;
        ensure!(bytes.len() + c.len() <= max, "response too large");
        bytes.extend_from_slice(&c);
    }
    Ok(bytes)
}
fn retry_after(value: &str) -> Duration {
    value
        .parse::<f64>()
        .ok()
        .filter(|s| s.is_finite())
        .map(|s| Duration::from_secs_f64(s.clamp(0.0, 86400.0)))
        .or_else(|| {
            httpdate::parse_http_date(value).ok().map(|t| {
                t.duration_since(std::time::SystemTime::now())
                    .unwrap_or_default()
                    .min(Duration::from_secs(86400))
            })
        })
        .unwrap_or(Duration::from_millis(250))
}
fn error_codes(v: &Value) -> Vec<String> {
    let obj = v.get("error").unwrap_or(v);
    ["code", "type", "status"]
        .iter()
        .filter_map(|k| obj.get(k))
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string())
                .to_lowercase()
        })
        .collect()
}
pub fn leading_object(text: &str) -> Option<&str> {
    let s = text.trim_start();
    if !s.starts_with('{') {
        return None;
    }
    let mut depth = 0;
    let mut quoted = false;
    let mut escaped = false;
    for (i, c) in s.char_indices() {
        if quoted {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                quoted = false;
            }
        } else {
            match c {
                '"' => quoted = true,
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(&s[..i + 1]);
                    }
                }
                _ => {}
            }
        }
    }
    None
}
#[async_trait]
pub trait Embeddings: Send + Sync {
    fn key(&self) -> &str;
    async fn encode(&self, texts: &[String], audit: &dyn AuditSink) -> Result<Vec<Vec<f64>>>;
}
pub struct Embedder {
    config: Route,
    key: String,
    client: reqwest::Client,
}
impl Embedder {
    pub fn new(config: Route) -> Result<Self> {
        let key = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&json!([
                config.base_url.trim_end_matches('/'),
                config.model
            ]))?)
        );
        Ok(Self {
            config,
            key,
            client: client()?,
        })
    }
}
#[async_trait]
impl Embeddings for Embedder {
    fn key(&self) -> &str {
        &self.key
    }
    async fn encode(&self, texts: &[String], audit: &dyn AuditSink) -> Result<Vec<Vec<f64>>> {
        let p = json!({"model":self.config.model,"input":texts});
        audit
            .record(Audit::new("embedding", "started", p.clone()))
            .await?;
        let raw = match http_json(
            &self.client,
            &self.config,
            "embeddings",
            &p,
            Duration::from_secs(12),
        )
        .await
        {
            Ok(v) => v,
            Err(e) => {
                audit
                    .record(Audit::new(
                        "embedding",
                        "failed",
                        json!({"status":e.status,"body":e.body}),
                    ))
                    .await?;
                return Err(ModelError::format("embedding").into());
            }
        };
        audit
            .record(Audit::new("embedding", "received", raw.clone()))
            .await?;
        let validate = || -> Result<Vec<Vec<f64>>> {
            let mut values = raw["data"]
                .as_array()
                .ok_or_else(|| ModelError::format("embedding"))?
                .clone();
            values.sort_by_key(|v| v["index"].as_u64());
            ensure!(values.len() == texts.len(), "invalid embedding count");
            let mut out = vec![];
            for (i, v) in values.iter().enumerate() {
                ensure!(
                    v["index"].as_u64() == Some(i as u64),
                    "invalid embedding index"
                );
                let vector: Vec<f64> = serde_json::from_value(v["embedding"].clone())?;
                valid_vector(&vector)?;
                if let Some(first) = out.first() {
                    let first: &Vec<f64> = first;
                    ensure!(first.len() == vector.len(), "embedding dimensions differ");
                }
                out.push(vector);
            }
            Ok(out)
        };
        match validate() {
            Ok(v) => Ok(v),
            Err(_) => {
                audit
                    .record(Audit::new("embedding", "invalid", Value::Null))
                    .await?;
                Err(ModelError::format("embedding").into())
            }
        }
    }
}
pub type SharedModel = Arc<dyn LanguageModel>;
