mod common;
use anyhow::Result;
use async_trait::async_trait;
use common::*;
use discord_yakuma::{
    catchup::{
        Catchup, Guards, RedactingAudit, Scan, Timezone, chunks, render, rewrite, sanitize, scan,
        transcript, validate_catchup,
    },
    commands::{ChannelKind, CommandRequest, Commands, registration_with_catchup},
    config::{CatchupLimits, Config, FileConfig},
    conversation::Conversation,
    discord::{Gateway, RateLimited},
    journal::AuditSink,
    model::LanguageModel,
    types::*,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

const CHANNEL: &str = "333000000000000002";
fn end() -> i64 {
    chrono::DateTime::parse_from_rfc3339("2026-12-02T04:00:00Z")
        .unwrap()
        .timestamp_millis()
}
fn request() -> CommandRequest {
    CommandRequest {
        invocation: CommandInvocation {
            id: "999000000000000000".into(),
            guild_id: Some(scope(CHANNEL).guild_id),
            channel_id: Some(CHANNEL.into()),
            actor_id: USER.into(),
            nickname: "小明".into(),
            command_name: "catchup".into(),
            occurred_at: end(),
            input_text: None,
        },
        scope: Some(scope(CHANNEL)),
        channel_kind: ChannelKind::GuildText,
        manage_channels: false,
        bot_view: true,
        bot_send: true,
        bot_history: true,
        member_view: true,
        member_history: true,
        hours: None,
    }
}
fn raw(id: usize, author: &str, age_ms: i64, text: &str) -> Value {
    json!({"id":id.to_string(),"type":0,"author":{"id":author,"global_name":if author == USER {"小明"} else {"阿美"},"bot":author == BOT || author == PEER},"content":text,"timestamp":chrono::DateTime::from_timestamp_millis(end() - age_ms).unwrap().to_rfc3339(),"attachments":[]})
}
#[derive(Default)]
struct Pages {
    pages: Mutex<VecDeque<Result<Vec<Value>>>>,
    cursors: Mutex<Vec<String>>,
}
impl Pages {
    fn new(pages: Vec<Vec<Value>>) -> Self {
        Self {
            pages: Mutex::new(pages.into_iter().map(Ok).collect()),
            ..Self::default()
        }
    }
}
#[async_trait]
impl Gateway for Pages {
    fn bot_id(&self) -> &str {
        BOT
    }
    async fn inspect(&self, s: &Scope) -> Result<Option<Scope>> {
        Ok(Some(s.clone()))
    }
    async fn history(&self, _: &str, _: &str, _: usize) -> Result<Vec<Message>> {
        unreachable!()
    }
    async fn history_page(&self, channel: &str, before: &str, limit: usize) -> Result<Vec<Value>> {
        assert_eq!(channel, CHANNEL);
        assert_eq!(limit, 100);
        self.cursors.lock().unwrap().push(before.into());
        self.pages
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Ok(vec![]))
    }
    async fn send(&self, _: &str, _: &str, _: &str) -> Result<Message> {
        unreachable!()
    }
    async fn edit(&self, _: &str, _: &str, _: &str) -> Result<Message> {
        unreachable!()
    }
    async fn find_thinking(&self, _: &str, _: &str, _: i64) -> Result<Option<String>> {
        unreachable!()
    }
    async fn discard_thinking(&self, _: &str, _: &str) -> Result<bool> {
        unreachable!()
    }
}
async fn scanned(pages: &Pages, r: &CommandRequest, c: &CatchupLimits) -> Scan {
    scan(
        pages,
        &HashSet::from([PEER.into()]),
        r.scope.as_ref().unwrap(),
        r,
        c,
    )
    .await
}
fn summary(n: usize) -> Value {
    json!({"overview":"阿美提議週六聚餐。","topics":[{"title":"聚餐","people":["阿美"],"points":["阿美提議週六六點見。"],"refs":[n]}],"open":[{"text":"尚未決定地點。","refs":[n]}]})
}
fn service(discord: Arc<dyn Gateway>, model: Arc<dyn LanguageModel>) -> Arc<Catchup> {
    Arc::new(Catchup {
        discord,
        conversation: Arc::new(Conversation {
            model,
            search: None,
            memory: None,
        }),
        peers: HashSet::from([PEER.into()]),
        guards: Guards::default(),
    })
}

#[tokio::test]
async fn windows_anchor_never_spoke_old_anchor_hours_and_history_floor() {
    let c = CatchupLimits::default();
    let mut r = request();
    let p = Pages::new(vec![vec![
        raw(9, OTHER, 1000, "新訊息"),
        raw(8, USER, 3600000, "上次發言"),
        raw(7, OTHER, 7200000, "舊訊息"),
    ]]);
    let out = scanned(&p, &r, &c).await;
    assert_eq!(out.start, end() - 3600000);
    assert_eq!(out.anchor.unwrap().id, "8");
    assert_eq!(out.messages.len(), 1);
    assert!(!out.partial);
    for author in [USER, OTHER] {
        let p = Pages::new(vec![vec![
            raw(9, OTHER, 1000, "最近"),
            raw(1, author, 13 * 3600000, "太舊"),
        ]]);
        let out = scanned(&p, &r, &c).await;
        assert_eq!(out.start, end() - 12 * 3600000);
        assert!(out.anchor.is_none());
        assert_eq!(out.messages.len(), 1);
    }
    r.hours = Some(2);
    let p = Pages::new(vec![vec![
        raw(9, OTHER, 1000, "最近"),
        raw(8, USER, 3600000, "仍包含我的訊息"),
        raw(7, OTHER, 3 * 3600000, "舊"),
    ]]);
    let out = scanned(&p, &r, &c).await;
    assert_eq!(out.start, end() - 2 * 3600000);
    assert!(out.anchor.is_none());
    assert_eq!(out.messages.len(), 2);
    r.scope.as_mut().unwrap().history_after = Some(end() - 1800000);
    let p = Pages::new(vec![vec![
        raw(9, OTHER, 1000, "最近"),
        raw(8, USER, 3600000, "界線前"),
    ]]);
    let out = scanned(&p, &r, &c).await;
    assert_eq!(out.start, end() - 1800000);
    assert!(out.anchor.is_none());
    assert_eq!(out.backfill.len(), 1);
}

#[tokio::test]
async fn pagination_raw_count_cursor_short_empty_cap_and_duplicate_stop() {
    let r = request();
    let mut c = CatchupLimits::default();
    let full = || {
        (101..=200)
            .rev()
            .map(|i| raw(i, OTHER, (201 - i) as i64 * 1000, "訊息"))
            .collect::<Vec<_>>()
    };
    let p = Pages::new(vec![full(), vec![raw(100, USER, 200000, "anchor")]]);
    let out = scanned(&p, &r, &c).await;
    assert_eq!(
        *p.cursors.lock().unwrap(),
        vec![r.invocation.id.clone(), "101".into()]
    );
    assert_eq!(out.messages.len(), 100);
    assert!(!out.partial);
    let p = Pages::new(vec![full(), vec![]]);
    assert!(!scanned(&p, &r, &c).await.partial);
    assert_eq!(p.cursors.lock().unwrap().len(), 2);
    c.page_cap = 1;
    let p = Pages::new(vec![full()]);
    let out = scanned(&p, &r, &c).await;
    assert!(out.partial);
    assert_eq!(p.cursors.lock().unwrap().len(), 1);
    c.page_cap = 10;
    let p = Pages::new(vec![full(), full()]);
    let out = scanned(&p, &r, &c).await;
    assert!(out.partial);
    assert_eq!(out.messages.len(), 100);
    c.max_messages = 50;
    let p = Pages::new(vec![full(), vec![]]);
    let out = scanned(&p, &r, &c).await;
    assert_eq!(out.skipped, 50);
    assert_eq!(out.messages.len(), 50);
    assert_eq!(out.messages[0].id, "151");
}

#[tokio::test]
async fn rate_limits_retry_same_page_at_most_twice_and_keep_partial_results() {
    let p = Pages::default();
    let rate = || {
        Err(RateLimited {
            retry_after: Some(Duration::ZERO),
        }
        .into())
    };
    p.pages
        .lock()
        .unwrap()
        .extend([rate(), rate(), Ok(vec![raw(9, OTHER, 1000, "成功")])]);
    let r = request();
    let c = CatchupLimits::default();
    let out = scanned(&p, &r, &c).await;
    assert!(!out.partial);
    assert_eq!(out.messages.len(), 1);
    assert_eq!(p.cursors.lock().unwrap().len(), 3);
    assert!(
        p.cursors
            .lock()
            .unwrap()
            .iter()
            .all(|v| v == &r.invocation.id)
    );
    let p = Pages::default();
    p.pages
        .lock()
        .unwrap()
        .extend([rate(), rate(), rate(), Ok(vec![])]);
    assert!(scanned(&p, &r, &c).await.partial);
    assert_eq!(p.cursors.lock().unwrap().len(), 3);
    let p = Pages::default();
    p.pages.lock().unwrap().push_back(Err(RateLimited {
        retry_after: Some(Duration::from_secs(6)),
    }
    .into()));
    assert!(scanned(&p, &r, &c).await.partial);
    assert_eq!(p.cursors.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn filters_webhooks_system_thinking_runaway_bots_and_attachment_markers() {
    let mut rows = vec![
        raw(19, OTHER, 1000, "人類"),
        raw(18, BOT, 2000, "本 Bot"),
        raw(17, PEER, 3000, "同伴"),
        raw(16, "stranger", 4000, "廣告"),
    ];
    rows[3]["author"]["bot"] = json!(true);
    let mut webhook = raw(15, OTHER, 5000, "webhook");
    webhook["webhook_id"] = json!("5");
    rows.push(webhook);
    let mut system = raw(14, USER, 6000, "system不是anchor");
    system["type"] = json!(7);
    rows.push(system);
    rows.push(raw(13, BOT, 7000, THINKING));
    rows.push(raw(12, BOT, 8000, "}``` }``` }``` }``` }```"));
    let mut image = raw(11, OTHER, 9000, "");
    image["attachments"] = json!([{"content_type":"image/png"}]);
    rows.push(image);
    let mut file = raw(10, OTHER, 10000, "");
    file["attachments"] = json!([{"content_type":"application/pdf"}]);
    rows.push(file);
    rows.push(raw(9, OTHER, 11000, ""));
    let r = request();
    let mut c = CatchupLimits::default();
    let out = scanned(&Pages::new(vec![rows.clone()]), &r, &c).await;
    assert!(out.anchor.is_none());
    assert_eq!(out.messages.len(), 5);
    assert_eq!(out.messages[0].text, "[附件]");
    assert_eq!(out.messages[1].text, "[圖片]");
    assert_eq!(out.messages.iter().filter(|m| m.is_bot).count(), 2);
    assert_eq!(out.backfill.len(), 7); // history predicate includes empty/runaway but never Thinking.
    assert!(
        out.backfill
            .iter()
            .all(|m| !["16", "15", "14", "13"].contains(&m.id.as_str()))
    );
    c.include_peer_bots = false;
    let out = scanned(&Pages::new(vec![rows]), &r, &c).await;
    assert_eq!(out.messages.len(), 4);
    assert!(out.backfill.iter().any(|m| m.author_id == PEER));
}

#[test]
fn transcript_names_mentions_emojis_reply_indices_clipping_and_timezone() {
    let mut a = message("1", "第一句");
    a.created_at = end();
    let mut b = message(
        "2",
        &format!(
            "<@{}> <@!{}> <@123> <:hi:456> <a:dance:789> {}",
            USER,
            USER,
            "長".repeat(500)
        ),
    );
    b.created_at = end();
    b.reference_id = Some("1".into());
    b.is_bot = true;
    b.author = "名".repeat(100);
    let zone = Timezone::load("Asia/Hong_Kong").unwrap();
    let t = transcript(
        &[a, b],
        &HashMap::from([(USER.into(), "小明".into())]),
        &zone,
    );
    assert_eq!(t[0]["t"], "12:00");
    assert_eq!(t[1]["i"], 2);
    assert_eq!(t[1]["re"], 1);
    assert_eq!(t[1]["bot"], true);
    assert!(
        t[1]["x"]
            .as_str()
            .unwrap()
            .starts_with("@小明 @小明 @某人 :hi: :dance:")
    );
    assert_eq!(utf16_len(t[1]["x"].as_str().unwrap()), 400);
    assert_eq!(utf16_len(t[1]["a"].as_str().unwrap()), 80);
    assert_eq!(rewrite("<@123>", &HashMap::new()), "@某人");
    assert!(Timezone::load("../etc/passwd").is_err());
    assert!(Timezone::load("No/Such_Zone").is_err());
    let ny = Timezone::load("America/New_York").unwrap();
    assert_eq!(ny.format(end(), "%H:%M"), "23:00");
    let summer = chrono::DateTime::parse_from_rfc3339("2026-07-02T04:00:00Z")
        .unwrap()
        .timestamp_millis();
    assert_eq!(ny.format(summer, "%H:%M"), "00:00");
}

#[test]
fn strict_schema_bounds_and_chunk_global_indices() {
    assert!(validate_catchup(&summary(1), 1));
    for invalid in [
        json!({}),
        json!({"overview":"ok","topics":[],"open":[],"extra":true}),
    ] {
        assert!(!validate_catchup(&invalid, 1));
    }
    for pointer in ["/topics/0/refs", "/open/0/refs"] {
        for refs in [
            json!([0]),
            json!([2]),
            json!([1.0]),
            json!(["1"]),
            json!([1, 1, 1, 1]),
        ] {
            let mut v = summary(1);
            *v.pointer_mut(pointer).unwrap() = refs;
            assert!(!validate_catchup(&v, 1));
        }
    }
    for (pointer, value) in [
        ("/overview", json!("x".repeat(301))),
        ("/topics/0/title", json!("x".repeat(41))),
        ("/topics/0/points", json!(["x".repeat(121)])),
        (
            "/topics/0/people",
            json!(["a", "b", "c", "d", "e", "f", "g"]),
        ),
        ("/open/0/text", json!("x".repeat(121))),
        ("/topics/0/points", json!(["a", "b", "c", "d", "e"])),
        ("/topics/0/extra", json!("bad")),
    ] {
        let mut v = summary(1);
        if let Some(slot) = v.pointer_mut(pointer) {
            *slot = value;
        } else {
            v["topics"][0]["extra"] = value;
        }
        assert!(!validate_catchup(&v, 1), "{pointer}");
    }
    let entries: Vec<_> = (1..=100)
        .map(|i| json!({"i":i,"x":"字".repeat(400)}))
        .collect();
    let parts = chunks(&entries, 16000);
    assert!(parts.len() >= 3);
    assert!(
        parts
            .iter()
            .all(|p| json!(p).to_string().chars().count() <= 16000)
    );
    assert_eq!(parts.into_iter().flatten().collect::<Vec<_>>(), entries);
}

#[test]
fn render_generated_links_only_reasoning_removed_budget_and_trimming_priority() {
    let r = request();
    let zone = Timezone::load("Asia/Hong_Kong").unwrap();
    let mut m = message("11", &format!("<@{}> 看一下", USER));
    m.author_id = OTHER.into();
    m.author = "阿美".into();
    let out = Scan {
        messages: vec![m],
        start: end() - 3600000,
        partial: true,
        skipped_bots: 2,
        ..Scan::default()
    };
    let mut s = summary(1);
    s["overview"] = json!(
        "<think>不可見推理</think>@everyone @here https://evil.example/x [標籤](https://evil.example/y) 總覽"
    );
    let c = CatchupLimits::default();
    let text = render(&out, Some(&s), r.scope.as_ref().unwrap(), &r, &c, &zone);
    assert!(text.contains(&format!(
        "[#1](<https://discord.com/channels/{}/{}/11>)",
        r.scope.as_ref().unwrap().guild_id,
        CHANNEL
    )));
    assert!(text.contains("阿美提到你"));
    assert!(text.contains("@\u{200b}everyone"));
    assert!(text.contains("@\u{200b}here"));
    assert!(!text.contains("evil.example"));
    assert!(!text.contains("不可見推理"));
    assert!(text.contains("部分結果"));
    let mut c = c;
    c.max_reply_chars = 500;
    s["topics"][0]["points"] = json!([
        "甲".repeat(120),
        "乙".repeat(120),
        "丙".repeat(120),
        "丁".repeat(120)
    ]);
    s["topics"]
        .as_array_mut()
        .unwrap()
        .push(json!({"title":"尾部話題","people":[],"points":["尾".repeat(120)],"refs":[1]}));
    s["open"] = json!([{"text":"待".repeat(120),"refs":[1]}]);
    let text = render(&out, Some(&s), r.scope.as_ref().unwrap(), &r, &c, &zone);
    assert!(utf16_len(&text) <= 500, "{}", utf16_len(&text));
    assert!(text.starts_with("📌 懶人包"));
    assert!(text.contains("▍與你有關：阿美提到你"));
    assert!(!text.contains("▍待回覆"));
    assert!(!text.contains("尾部話題"));
    assert_eq!(sanitize("&lt;think&gt;secret&lt;/think&gt;safe"), "safe");
    assert_eq!(sanitize("good<think>unclosed"), "good");
    assert_eq!(sanitize("discord.gg/invite evil.example.com/path"), "");
}

#[tokio::test]
async fn audit_redacts_input_output_error_and_filter_reasons_but_preserves_usage() {
    let log = AuditLog::default();
    let audit = RedactingAudit(&log);
    audit
        .record(Audit::new(
            "catchup",
            "started",
            json!({"model":"grok-4.7","input":[{"content":"TRANSCRIPT_SECRET"}]}),
        ))
        .await
        .unwrap();
    audit.record(Audit::new("catchup", "received", json!({"model":"grok-4.7","output":"SUMMARY_SECRET","usage":{"input_tokens":10,"input_tokens_details":{"cached_tokens":2},"output_tokens":3}}))).await.unwrap();
    audit
        .record(Audit::new(
            "filter_output",
            "reject",
            json!({"reason":"TRANSCRIPT_SECRET"}),
        ))
        .await
        .unwrap();
    audit
        .record(Audit::new(
            "catchup",
            "failed",
            json!({"body":"TRANSCRIPT_SECRET"}),
        ))
        .await
        .unwrap();
    let events = log.0.lock().unwrap();
    let encoded = serde_json::to_string(&*events).unwrap();
    assert!(!encoded.contains("SECRET"));
    assert_eq!(events[0].data["messageCount"], 1);
    assert!(events[0].data["chars"].as_u64().unwrap() > 0);
    assert_eq!(events[1].data["usage"]["input_tokens"], 10);
    assert_eq!(
        events[1].data["usage"]["input_tokens_details"]["cached_tokens"],
        2
    );
    assert_eq!(events[1].data.as_object().unwrap().len(), 2);
}

#[tokio::test]
async fn listed_empty_no_model_calls_backfill_epoch_and_command_result_no_reply() {
    let (_dir, store, journal) = store().await;
    let mut r = request();
    r.scope.as_mut().unwrap().history_after = Some(end() - 5000);
    let mut webhook = raw(7, OTHER, 3000, "不可保存");
    webhook["webhook_id"] = json!("1");
    let p = Arc::new(Pages::new(vec![vec![
        raw(9, OTHER, 1000, "TRANSCRIPT_SECRET"),
        raw(8, PEER, 2000, "同伴"),
        webhook,
        raw(6, OTHER, 6000, "歷史界線前"),
    ]]));
    let model = Arc::new(Scripted::new(vec![]));
    let commands = Commands {
        config: Arc::new(config()),
        store: store.clone(),
        journal: journal.clone(),
        embedder: None,
        catchup: Some(service(p, model.clone())),
    };
    let result = commands.execute(&r).await.unwrap();
    assert_eq!(result.code, "catchup_listed");
    assert!(result.reply.is_none());
    assert!(
        result
            .public
            .as_ref()
            .unwrap()
            .contains("TRANSCRIPT_SECRET")
    );
    assert!(
        !serde_json::to_string(&result)
            .unwrap()
            .contains("TRANSCRIPT_SECRET")
    );
    assert!(model.calls.lock().unwrap().is_empty());
    let saved = store.records("message").await.unwrap();
    assert_eq!(saved.len(), 2);
    assert!(
        saved
            .iter()
            .all(|v| ["9", "8"].contains(&v["id"].as_str().unwrap()))
    );
    let commands_saved = store.records("command").await.unwrap();
    assert_eq!(commands_saved[0]["result"]["reply"], Value::Null);
    assert!(
        !json!(commands_saved)
            .to_string()
            .contains("TRANSCRIPT_SECRET")
    );
    let p = Arc::new(Pages::new(vec![vec![]]));
    let result = service(p, model.clone())
        .run(&r, &CatchupLimits::default(), &store, &AuditLog::default())
        .await
        .unwrap();
    assert_eq!(result.code, "catchup_empty");
    assert!(result.public.unwrap().contains("沒有新訊息"));
    assert!(model.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn summarization_single_pass_and_map_reduce_newest_chunks_tone_language_and_indices() {
    let (_dir, store, _) = store().await;
    let r = request();
    let p = Arc::new(Pages::new(vec![
        (1..=6)
            .rev()
            .map(|i| raw(i, OTHER, (7 - i) as i64 * 1000, "而家決定聚餐喺邊？"))
            .collect(),
    ]));
    let model = Arc::new(Scripted::new(vec![("catchup", summary(6))]));
    let result = service(p, model.clone())
        .run(&r, &CatchupLimits::default(), &store, &AuditLog::default())
        .await
        .unwrap();
    assert_eq!(result.code, "catchup_summarized");
    {
        let calls = model.calls.lock().unwrap();
        assert!(calls[0].1.contains("香港粵語"));
        assert!(calls[0].1.contains("tone_reference_only"));
        assert!(calls[0].1.contains("厄魔"));
    }
    let rows = (1..=200)
        .rev()
        .map(|i| raw(i, OTHER, (201 - i) as i64 * 1000, &"資料".repeat(200)))
        .collect::<Vec<_>>();
    let p = Arc::new(Pages::new(vec![
        rows[..100].to_vec(),
        rows[100..].to_vec(),
        vec![],
    ]));
    let model = Arc::new(Scripted::new(vec![
        ("catchup_map", summary(200)),
        ("catchup_map", summary(200)),
        ("catchup_reduce", summary(200)),
    ]));
    let c = CatchupLimits {
        single_pass_chars: 4000,
        max_chunks: 2,
        ..CatchupLimits::default()
    };
    let result = service(p, model.clone())
        .run(&r, &c, &store, &AuditLog::default())
        .await
        .unwrap();
    assert!(result.public.unwrap().contains("只涵蓋最近"));
    let calls = model.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].0, "catchup_reduce");
    let first = calls[0].2.as_array().unwrap();
    assert!(first[0]["i"].as_u64().unwrap() > 1);
    assert_eq!(calls[1].2.as_array().unwrap().last().unwrap()["i"], 200);
}

#[tokio::test]
async fn adult_input_output_filters_and_fixed_refusal_also_on_list_path() {
    let (_dir, store, _) = store().await;
    let mut r = request();
    r.scope.as_mut().unwrap().adult = true;
    let p = Arc::new(Pages::new(vec![vec![raw(9, OTHER, 1000, "測試")]]));
    let model = Arc::new(Scripted::new(vec![(
        "filter_input",
        json!({"verdict":"reject","reason":"拒絕"}),
    )]));
    let result = service(p, model.clone())
        .run(&r, &CatchupLimits::default(), &store, &AuditLog::default())
        .await
        .unwrap();
    assert_eq!(result.public.unwrap(), REFUSAL);
    assert_eq!(model.calls.lock().unwrap().len(), 1);
    let p = Arc::new(Pages::new(vec![vec![raw(9, OTHER, 1000, "測試")]]));
    let model = Arc::new(Scripted::new(vec![
        ("filter_input", json!({"verdict":"allow"})),
        ("filter_output", json!({"verdict":"reject"})),
    ]));
    let result = service(p, model.clone())
        .run(&r, &CatchupLimits::default(), &store, &AuditLog::default())
        .await
        .unwrap();
    assert_eq!(result.public.unwrap(), REFUSAL);
    assert_eq!(model.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn permissions_channel_hours_and_disabled_refuse_without_fetch() {
    let (_dir, store, _) = store().await;
    let p = Arc::new(Pages::default());
    let model = Arc::new(Scripted::new(vec![]));
    let service = service(p.clone(), model);
    let c = CatchupLimits::default();
    for field in 0..4 {
        let mut r = request();
        match field {
            0 => r.member_view = false,
            1 => r.member_history = false,
            2 => r.bot_view = false,
            _ => r.bot_history = false,
        }
        assert_eq!(
            service
                .run(&r, &c, &store, &AuditLog::default())
                .await
                .unwrap()
                .code,
            "catchup_missing_permissions"
        );
    }
    let mut r = request();
    r.channel_kind = ChannelKind::Other;
    assert_eq!(
        service
            .run(&r, &c, &store, &AuditLog::default())
            .await
            .unwrap()
            .code,
        "catchup_channel_unsupported"
    );
    r = request();
    r.hours = Some(13);
    assert_eq!(
        service
            .run(&r, &c, &store, &AuditLog::default())
            .await
            .unwrap()
            .code,
        "catchup_failed"
    );
    let c = CatchupLimits {
        enabled: false,
        ..c
    };
    assert_eq!(
        service
            .run(&request(), &c, &store, &AuditLog::default())
            .await
            .unwrap()
            .code,
        "catchup_failed"
    );
    assert!(p.cursors.lock().unwrap().is_empty());
}

#[test]
fn guards_single_flight_global_cooldown_hourly_and_cancellation_drop() {
    let guards = Guards::default();
    let mut c = CatchupLimits::default();
    let a = guards.enter("a", "a", 0, &c).unwrap();
    assert!(matches!(guards.enter("b", "a", 0, &c), Err("catchup_busy")));
    let b = guards.enter("b", "b", 0, &c).unwrap();
    assert!(matches!(guards.enter("c", "c", 0, &c), Err("catchup_busy")));
    drop(a);
    drop(b);
    assert!(matches!(
        guards.enter("a", "a", 1000, &c),
        Err("catchup_cooldown")
    ));
    drop(guards.enter("a", "a", 120000, &c).unwrap());
    c.cooldown_seconds = 0;
    c.max_runs_per_channel_per_hour = 1;
    drop(guards.enter("d", "d", 0, &c).unwrap());
    assert!(matches!(
        guards.enter("e", "d", 1000, &c),
        Err("catchup_busy")
    ));
    drop(guards.enter("e", "d", 3600001, &c).unwrap());
}

#[test]
fn config_defaults_strict_ranges_timezone_and_registration_localizations() {
    let file: FileConfig = serde_json::from_value(json!({})).unwrap();
    let c = file.catchup;
    assert!(c.enabled && c.persist_fetched && c.include_peer_bots);
    assert_eq!(c.max_hours, 12);
    assert_eq!(c.max_messages, 600);
    let commands = registration_with_catchup(true, &c);
    let cmd = commands.iter().find(|v| v["name"] == "catchup").unwrap();
    assert_eq!(cmd["name_localizations"]["zh-TW"], "懶人包");
    assert_eq!(
        cmd["description_localizations"]["zh-TW"],
        cmd["description"]
    );
    assert_eq!(cmd["contexts"], json!([0]));
    assert_eq!(cmd["options"][0]["type"], 4);
    assert_eq!(cmd["options"][0]["max_value"], 12);
    assert_eq!(cmd["options"].as_array().unwrap().len(), 1);
    let disabled = CatchupLimits {
        enabled: false,
        ..c.clone()
    };
    assert!(
        !registration_with_catchup(false, &disabled)
            .iter()
            .any(|v| v["name"] == "catchup")
    );
    let c24 = CatchupLimits {
        max_hours: 24,
        ..c.clone()
    };
    assert_eq!(
        registration_with_catchup(true, &c24).last().unwrap()["options"][0]["max_value"],
        24
    );
    assert!(serde_json::from_value::<FileConfig>(json!({"catchup":{"public":true}})).is_err());
    for (name, low, high) in [
        ("maxHours", 0, 25),
        ("minMessages", 0, 51),
        ("maxMessages", 49, 2001),
        ("pageCap", 0, 31),
        ("singlePassChars", 3999, 60001),
        ("maxChunks", 0, 9),
        ("maxReplyChars", 499, 1991),
        ("cooldownSeconds", 3601, 3601),
        ("maxConcurrent", 0, 9),
        ("maxRunsPerChannelPerHour", 0, 121),
    ] {
        for number in [low, high] {
            let mut v = serde_json::to_value(&c).unwrap();
            v[name] = json!(number);
            let invalid: CatchupLimits = serde_json::from_value(v).unwrap();
            assert!(invalid.validate().is_err(), "{name} {number}");
        }
    }
    let file: FileConfig = serde_json::from_value(json!({"catchup":{"maxHours":0}})).unwrap();
    assert!(Config::from_env(&HashMap::new(), file).is_err());
}
