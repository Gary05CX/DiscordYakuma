mod common;
use anyhow::Result;
use async_trait::async_trait;
use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::post,
};
use discord_yakuma::{
    config::{Failover, Route, Tuning},
    journal::{AuditSink, JournalError},
    model::{Embedder, Embeddings, LanguageModel, NoScope, ScopeGuard, Shape, XaiModel},
    types::Audit,
};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
#[derive(Clone)]
struct Reply {
    status: u16,
    body: String,
    retry: Option<String>,
    delay: Duration,
}
fn reply(value: Value) -> Reply {
    Reply {
        status: 200,
        body: value.to_string(),
        retry: Some("0".into()),
        delay: Duration::ZERO,
    }
}
fn complete(content: &str) -> Value {
    json!({"model":"grok-4.7","status":"completed","output":[{"type":"reasoning","encrypted_content":"fixture-ciphertext"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":content}]}],"usage":{"input_tokens":100,"input_tokens_details":{"cached_tokens":20},"output_tokens":30,"output_tokens_details":{"reasoning_tokens":10}},"service_tier":"default"})
}
#[derive(Default)]
struct Server {
    replies: Mutex<VecDeque<Reply>>,
    calls: Mutex<Vec<Value>>,
}
async fn endpoint(
    State(state): State<Arc<Server>>,
    headers: HeaderMap,
    axum::Json(payload): axum::Json<Value>,
) -> impl IntoResponse {
    assert_eq!(
        headers.get("authorization").unwrap(),
        "Bearer fixture-not-secret"
    );
    state.calls.lock().unwrap().push(payload);
    let response = state
        .replies
        .lock()
        .unwrap()
        .pop_front()
        .expect("mock replies exhausted");
    tokio::time::sleep(response.delay).await;
    let mut headers = HeaderMap::new();
    headers.insert("content-type", "application/json".parse().unwrap());
    headers.insert("x-request-id", "fixture-request".parse().unwrap());
    if let Some(retry) = response.retry {
        headers.insert("retry-after", retry.parse().unwrap());
    }
    (
        StatusCode::from_u16(response.status).unwrap(),
        headers,
        response.body,
    )
}
async fn setup(replies: Vec<Reply>) -> (Arc<Server>, Route, tokio::task::JoinHandle<()>) {
    let server = Arc::new(Server {
        replies: Mutex::new(replies.into()),
        calls: Mutex::new(vec![]),
    });
    let router = Router::new()
        .route("/v1/responses", post(endpoint))
        .route("/v1/embeddings", post(endpoint))
        .with_state(server.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (
        server,
        Route {
            id: "primary".into(),
            base_url: format!("http://{addr}/v1"),
            api_key: Some("fixture-not-secret".into()),
            model: "grok-4.7".into(),
            tuning: Tuning {
                effort: Some("high".into()),
                control_effort: Some("none".into()),
                review_effort: Some("low".into()),
                ..Tuning::default()
            },
        },
        task,
    )
}
async fn ask(
    model: &XaiModel,
    stage: &str,
    shape: Shape,
    audit: &dyn AuditSink,
    guard: &dyn ScopeGuard,
) -> Result<Value> {
    model
        .json(
            stage,
            "只輸出 JSON。",
            &json!({"self":{"id":common::BOT},"conversation":"channel:one"}),
            shape,
            audit,
            guard,
        )
        .await
}
#[tokio::test]
async fn catchup_stages_use_full_budget_retry_schema_and_redact_usage_audit() {
    let summary = json!({"overview":"SUMMARY_PRIVATE","topics":[],"open":[]});
    let (server, mut route, task) = setup(vec![
        reply(complete(
            "{\"overview\":\"bad\",\"topics\":[],\"open\":[],\"unknown\":true}",
        )),
        reply(complete(&summary.to_string())),
        reply(complete(&summary.to_string())),
        reply(complete(&summary.to_string())),
    ])
    .await;
    route.tuning.max_output_tokens = Some(4000);
    route.tuning.control_max_tokens = Some(200);
    route.tuning.review_max_tokens = Some(300);
    let model = XaiModel::new(vec![route], Failover::default()).unwrap();
    let log = common::AuditLog::default();
    let audit = discord_yakuma::catchup::RedactingAudit(&log);
    for stage in ["catchup", "catchup_map", "catchup_reduce"] {
        model
            .json(
                stage,
                "neutral",
                &json!([{"x":"TRANSCRIPT_PRIVATE"}]),
                Shape::Catchup { messages: 1 },
                &audit,
                &NoScope,
            )
            .await
            .unwrap();
    }
    let calls = server.calls.lock().unwrap();
    assert_eq!(calls.len(), 4);
    assert!(calls.iter().all(|v| v["max_output_tokens"] == 4000));
    assert_eq!(calls[0]["reasoning"]["effort"], "high");
    let events = log.0.lock().unwrap();
    let encoded = serde_json::to_string(&*events).unwrap();
    assert!(!encoded.contains("PRIVATE"));
    let received = events.iter().find(|e| e.outcome == "received").unwrap();
    assert_eq!(received.data["usage"]["input_tokens"], 100);
    assert!(received.data.get("output").is_none());
    assert!(
        discord_yakuma::pricing::Meter::from_response(&received.data, "https://api.x.ai/v1")
            .is_some()
    );
    task.abort();
}

#[tokio::test]
async fn responses_payload_stage_profiles_retry_recovery_raw_usage_and_safe_audit() {
    let mut incomplete = complete("");
    incomplete["status"] = json!("incomplete");
    incomplete["incomplete_details"] = json!({"reason":"max_output_tokens"});
    let (server, route, task) = setup(vec![
        reply(incomplete),
        reply(complete("{\"final_text\":\"完成\"}")),
        reply(complete("{\"action\":\"skip\",\"reason\":\"旁人對話\"}")),
        reply(complete("{\"verdict\":\"allow\"}")),
        reply(complete("{\"final_text\":\"答案\"}garbage")),
    ])
    .await;
    let model = XaiModel::new(vec![route], Failover::default()).unwrap();
    let audit = common::AuditLog::default();
    assert_eq!(
        ask(&model, "answer", Shape::Answer, &audit, &NoScope)
            .await
            .unwrap()["final_text"],
        "完成"
    );
    ask(&model, "decide", Shape::Decision, &audit, &NoScope)
        .await
        .unwrap();
    ask(&model, "filter_input", Shape::Verdict, &audit, &NoScope)
        .await
        .unwrap();
    assert_eq!(
        ask(&model, "answer", Shape::Answer, &audit, &NoScope)
            .await
            .unwrap()["final_text"],
        "答案"
    );
    let calls = server.calls.lock().unwrap();
    assert_eq!(calls.len(), 5);
    assert_eq!(calls[0]["reasoning"]["effort"], "high");
    assert_eq!(calls[1]["reasoning"]["effort"], "low");
    assert_eq!(
        calls[2]["reasoning"]["effort"], "low",
        "Grok cannot disable reasoning"
    );
    assert_eq!(calls[2]["max_output_tokens"], 1024);
    assert_eq!(calls[3]["max_output_tokens"], 2048);
    assert_eq!(calls[0]["max_output_tokens"], 4096);
    assert_eq!(calls[0]["store"], false);
    assert_eq!(calls[0]["text"]["format"]["type"], "json_object");
    assert!(calls[0].get("messages").is_none());
    assert!(
        calls[0]["prompt_cache_key"]
            .as_str()
            .unwrap()
            .starts_with("yakuma-")
    );
    let events = audit.0.lock().unwrap();
    assert_eq!(events.iter().filter(|e| e.outcome == "received").count(), 5);
    assert!(events.iter().any(|e| e.outcome == "recovered"));
    let text = serde_json::to_string(&*events).unwrap();
    assert!(text.contains("fixture-ciphertext"));
    assert!(!text.contains("fixture-not-secret"));
    task.abort();
}
#[tokio::test]
async fn controls_never_salvage_incomplete_trailing_or_policy_outputs() {
    for stage in ["decide", "search_gate", "filter_input", "filter_output"] {
        let text = if stage == "decide" {
            "{\"action\":\"reply\",\"reason\":\"x\"}tail"
        } else if stage == "search_gate" {
            "{\"public\":true}tail"
        } else {
            "{\"verdict\":\"allow\"}tail"
        };
        let mut value = complete(text);
        value["status"] = json!("incomplete");
        value["incomplete_details"] = json!({"reason":"max_output_tokens"});
        let (server, route, task) = setup(vec![reply(value.clone()), reply(value)]).await;
        let model = XaiModel::new(vec![route], Failover::default()).unwrap();
        let shape = if stage == "decide" {
            Shape::Decision
        } else if stage == "search_gate" {
            Shape::Public
        } else {
            Shape::Verdict
        };
        let audit = common::AuditLog::default();
        assert!(ask(&model, stage, shape, &audit, &NoScope).await.is_err());
        assert_eq!(server.calls.lock().unwrap().len(), 2);
        assert!(
            !audit
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.outcome == "recovered")
        );
        task.abort();
    }
    for content in [
        "prefix {\"final_text\":\"x\"}",
        "{\"final_text\":\"unfinished",
        "{\"final_text\":\"x\",\"extra\":true}",
    ] {
        let (server, mut route, task) = setup(vec![reply(complete(content))]).await;
        route.tuning.max_attempts = Some(1);
        let model = XaiModel::new(vec![route], Failover::default()).unwrap();
        assert!(
            ask(
                &model,
                "answer",
                Shape::Answer,
                &common::AuditLog::default(),
                &NoScope
            )
            .await
            .is_err()
        );
        assert_eq!(server.calls.lock().unwrap().len(), 1);
        task.abort();
    }
}
#[tokio::test]
async fn http_retry_bounds_and_long_retry_after_do_not_hold_worker() {
    for status in [400, 401, 402, 403, 404, 429, 503] {
        let first = Reply {
            status,
            body: json!({"error":{"code":"fixture_error"}}).to_string(),
            retry: Some(if status == 429 { "60" } else { "0" }.into()),
            delay: Duration::ZERO,
        };
        let (server, route, task) =
            setup(vec![first, reply(complete("{\"final_text\":\"完成\"}"))]).await;
        let model = XaiModel::new(vec![route], Failover::default()).unwrap();
        let result = ask(
            &model,
            "answer",
            Shape::Answer,
            &common::AuditLog::default(),
            &NoScope,
        )
        .await;
        if status == 503 {
            assert!(result.is_ok());
            assert_eq!(server.calls.lock().unwrap().len(), 2);
        } else {
            assert!(result.is_err());
            assert_eq!(server.calls.lock().unwrap().len(), 1);
        }
        task.abort();
    }
}
struct ChangeScope(AtomicUsize);
#[async_trait]
impl ScopeGuard for ChangeScope {
    async fn check(&self) -> Result<()> {
        if self.0.fetch_add(1, Ordering::SeqCst) > 0 {
            anyhow::bail!("scope_changed");
        }
        Ok(())
    }
}
struct FailedAudit;
#[async_trait]
impl AuditSink for FailedAudit {
    async fn record(&self, e: Audit) -> Result<()> {
        if e.outcome == "received" {
            return Err(JournalError.into());
        }
        Ok(())
    }
}
#[tokio::test]
async fn changed_scope_and_failed_audit_stop_paid_retries_and_fallback() {
    let (server, route, task) = setup(vec![
        reply(complete("invalid")),
        reply(complete("{\"final_text\":\"must not call\"}")),
    ])
    .await;
    let mut backup = route.clone();
    backup.id = "backup".into();
    let model = XaiModel::new(vec![route, backup], Failover::default()).unwrap();
    assert!(
        ask(
            &model,
            "answer",
            Shape::Answer,
            &common::AuditLog::default(),
            &ChangeScope(AtomicUsize::new(0))
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("scope_changed")
    );
    assert_eq!(server.calls.lock().unwrap().len(), 1);
    task.abort();
    let (server, route, task) = setup(vec![reply(complete("{\"final_text\":\"x\"}"))]).await;
    let model = XaiModel::new(vec![route], Failover::default()).unwrap();
    assert!(
        ask(&model, "answer", Shape::Answer, &FailedAudit, &NoScope)
            .await
            .unwrap_err()
            .is::<JournalError>()
    );
    assert_eq!(server.calls.lock().unwrap().len(), 1);
    task.abort();
}
#[tokio::test]
async fn quota_fallback_cooldown_and_policy_no_fallback() {
    let quota = Reply {
        status: 402,
        body: json!({"error":{"code":"insufficient_quota"}}).to_string(),
        retry: Some("0".into()),
        delay: Duration::ZERO,
    };
    let (server, mut route, task) = setup(vec![
        quota,
        reply(complete("{\"final_text\":\"backup\"}")),
        reply(complete("{\"final_text\":\"still backup\"}")),
        reply(complete("{\"final_text\":\"primary recovered\"}")),
    ])
    .await;
    route.tuning.max_attempts = Some(1);
    let mut backup = route.clone();
    backup.id = "backup".into();
    backup.model = "fixture-backup".into();
    let model = XaiModel::new(
        vec![route, backup],
        Failover {
            quota_cooldown_seconds: 1,
            failure_cooldown_seconds: 1,
        },
    )
    .unwrap();
    let audit = common::AuditLog::default();
    ask(&model, "answer", Shape::Answer, &audit, &NoScope)
        .await
        .unwrap();
    ask(&model, "draft", Shape::Answer, &audit, &NoScope)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1010)).await;
    ask(&model, "answer", Shape::Answer, &audit, &NoScope)
        .await
        .unwrap();
    assert_eq!(
        server
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|v| v["model"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["grok-4.7", "fixture-backup", "fixture-backup", "grok-4.7"]
    );
    assert!(
        audit
            .0
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.outcome == "provider_skipped")
    );
    task.abort();
    let policy = Reply {
        status: 403,
        body: json!({"error":{"code":"content_policy_violation"}}).to_string(),
        retry: Some("0".into()),
        delay: Duration::ZERO,
    };
    let (server, route, task) = setup(vec![policy]).await;
    let mut backup = route.clone();
    backup.id = "backup".into();
    let model = XaiModel::new(vec![route, backup], Failover::default()).unwrap();
    assert!(
        ask(
            &model,
            "filter_input",
            Shape::Verdict,
            &common::AuditLog::default(),
            &NoScope
        )
        .await
        .is_err()
    );
    assert_eq!(server.calls.lock().unwrap().len(), 1);
    task.abort();
}
#[tokio::test]
async fn embeddings_validate_indices_dimensions_nonzero_and_preserve_audit() {
    for data in [
        json!([{"index":0,"embedding":[1,0]},{"index":1,"embedding":[0,1]}]),
        json!([{"index":1,"embedding":[1,0]},{"index":1,"embedding":[0,1]}]),
        json!([{"index":0,"embedding":[0,0]},{"index":1,"embedding":[0,1]}]),
        json!([{"index":0,"embedding":[1]},{"index":1,"embedding":[0,1]}]),
    ] {
        let valid = data[0]["index"] == 0 && data[0]["embedding"] == json!([1, 0]);
        let (server, route, task) = setup(vec![reply(
            json!({"data":data,"usage":{"input_tokens":10}}),
        )])
        .await;
        let emb = Embedder::new(route).unwrap();
        let audit = common::AuditLog::default();
        let result = emb.encode(&["一".into(), "二".into()], &audit).await;
        assert_eq!(result.is_ok(), valid);
        assert_eq!(server.calls.lock().unwrap().len(), 1);
        assert!(
            audit
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|e| e.outcome == "received")
        );
        task.abort();
    }
}
