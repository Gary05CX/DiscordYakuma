mod common;
use common::*;
use discord_yakuma::{
    app::Services,
    commands::{ChannelKind, CommandRequest, Commands, registration, split_memory},
    config::Database,
    journal::Journal,
    store::Store,
    types::*,
};
use serde_json::json;
use std::sync::{Arc, atomic::Ordering};
fn request(
    id: &str,
    name: &str,
    channel: Option<Scope>,
    user: &str,
    content: Option<&str>,
) -> CommandRequest {
    CommandRequest {
        invocation: CommandInvocation {
            id: id.into(),
            guild_id: channel.as_ref().map(|s| s.guild_id.clone()),
            channel_id: channel.as_ref().map(|s| s.channel_id.clone()),
            actor_id: user.into(),
            nickname: "管理員".into(),
            command_name: name.into(),
            occurred_at: now() - 1000,
            input_text: content.map(str::to_owned),
        },
        channel_kind: if channel.is_some() {
            ChannelKind::GuildText
        } else {
            ChannelKind::Dm
        },
        scope: channel,
        manage_channels: true,
        bot_view: true,
        bot_send: true,
        bot_history: true,
        member_view: true,
        member_history: true,
        hours: None,
    }
}
#[tokio::test]
async fn manual_import_allowlist_authorized_global_dm_and_local_epoch_scope_are_atomic_and_idempotent()
 {
    let (_dir, store, journal) = store().await;
    let mut config = config();
    config.allowed_memory_users.insert(USER.into());
    let embeddings = Arc::new(FakeEmbeddings::default());
    let commands = Commands {
        config: Arc::new(config),
        store: store.clone(),
        journal: journal.clone(),
        embedder: Some(embeddings.clone()),
        catchup: None,
    };
    let channel = scope("333000000000000002");
    let denied = request("denied", "remember", None, OTHER, Some("不得匯入"));
    assert_eq!(
        commands.execute(&denied).await.unwrap().code,
        "memory_user_not_allowed"
    );
    assert_eq!(embeddings.calls.load(Ordering::SeqCst), 0);
    assert!(store.records("manual").await.unwrap().is_empty());
    let dm = request(
        "dm:one",
        "remember",
        None,
        USER,
        Some("營業時間是早上九時至下午六時。"),
    );
    assert_eq!(
        commands.execute(&dm).await.unwrap().reply.as_deref(),
        Some("已寫入 1 段共用參考資料，可供這隻 Bot 在各頻道回答時檢索。")
    );
    let local = request(
        "local",
        "remember",
        Some(channel.clone()),
        USER,
        Some("集合地點是車站東門。"),
    );
    assert_eq!(
        commands.execute(&local).await.unwrap().code,
        "memory_stored"
    );
    assert_eq!(store.records("manual").await.unwrap().len(), 2);
    assert!(store.records("message").await.unwrap().is_empty());
    assert!(store.records("turn").await.unwrap().is_empty());
    assert!(
        store
            .scope(&channel.channel_id)
            .await
            .unwrap()
            .unwrap()
            .installed_at
            .is_none()
    );
    let current = turn("18500000000000000001", &channel.channel_id);
    let search = |t: Turn, key: &str, vector: Vec<f64>| {
        let store = store.clone();
        let key = key.to_owned();
        async move {
            store
                .search(&t, key, vector, "1".into(), vec![], 0.7, 5)
                .await
                .unwrap()
        }
    };
    assert_eq!(
        search(current.clone(), "fixture-embedding", vec![1.0, 0.0])
            .await
            .len(),
        2
    );
    let mut elsewhere = current.clone();
    elsewhere.scope.guild_id = "333000000000000099".into();
    elsewhere.scope.channel_id = "333000000000000098".into();
    elsewhere.scope.epoch = 99;
    let matches = search(elsewhere, "fixture-embedding", vec![1.0, 0.0]).await;
    assert_eq!(matches.len(), 1);
    assert!(matches[0].text.contains("營業時間"));
    assert!(
        search(current.clone(), "other-model", vec![1.0, 0.0])
            .await
            .is_empty()
    );
    assert!(
        search(current.clone(), "fixture-embedding", vec![1.0, 0.0, 0.0])
            .await
            .is_empty()
    );
    assert!(
        search(current.clone(), "fixture-embedding", vec![0.0, 1.0])
            .await
            .is_empty()
    );
    let mut duplicate = dm.clone();
    duplicate.invocation.input_text = Some("不可覆寫".into());
    commands.execute(&duplicate).await.unwrap();
    assert_eq!(store.records("manual").await.unwrap().len(), 2);
    assert!(
        !store
            .records("manual")
            .await
            .unwrap()
            .iter()
            .any(|v| v["text"] == "不可覆寫")
    );
    let failed = request(
        "atomic",
        "remember",
        Some(channel.clone()),
        USER,
        Some("輸入"),
    );
    journal
        .append(Entry::CommandReceived {
            invocation: failed.invocation.clone(),
        })
        .await
        .unwrap();
    let s = store.scope(&channel.channel_id).await.unwrap().unwrap();
    assert!(
        store
            .remember(
                Some(s),
                failed.invocation.clone(),
                "fixture-embedding".into(),
                vec![("第一段".into(), vec![1.0, 0.0]), ("第二段".into(), vec![])]
            )
            .await
            .is_err()
    );
    assert_eq!(store.records("manual").await.unwrap().len(), 2);
    let mut changed = channel;
    changed.adult = true;
    changed.observed_at = now() + 1000;
    journal
        .commit(Entry::Channel {
            scope: changed.clone(),
        })
        .await
        .unwrap();
    let new_scope = store.scope(&changed.channel_id).await.unwrap().unwrap();
    assert_eq!(new_scope.epoch, 1);
    let mut adult = current;
    adult.scope = new_scope;
    let matches = search(adult, "fixture-embedding", vec![1.0, 0.0]).await;
    assert_eq!(matches.len(), 1);
    assert!(matches[0].text.contains("營業時間"));
}
#[tokio::test]
async fn install_permissions_errors_uninstall_history_and_stale_age_isolation() {
    let (_dir, store, journal) = store().await;
    let commands = Commands {
        config: Arc::new(config()),
        store: store.clone(),
        journal: journal.clone(),
        embedder: None,
        catchup: None,
    };
    let channel = scope("333000000000000002");
    let mut r = request("1", "install", Some(channel.clone()), USER, None);
    r.manage_channels = false;
    assert_eq!(
        commands.execute(&r).await.unwrap().code,
        "missing_manage_channels"
    );
    r.manage_channels = true;
    r.channel_kind = ChannelKind::Other;
    r.invocation.id = "2".into();
    assert_eq!(
        commands.execute(&r).await.unwrap().code,
        "guild_text_required"
    );
    r.channel_kind = ChannelKind::GuildText;
    r.bot_history = false;
    r.invocation.id = "3".into();
    assert_eq!(
        commands.execute(&r).await.unwrap().code,
        "missing_bot_permissions"
    );
    r.bot_history = true;
    r.invocation.id = "4".into();
    assert_eq!(commands.execute(&r).await.unwrap().changed, Some(true));
    r.invocation.id = "5".into();
    assert_eq!(commands.execute(&r).await.unwrap().changed, Some(false));
    let old = turn("18500000000000000000", &channel.channel_id);
    journal
        .append(Entry::Incoming {
            turn: old.clone(),
            eligible: false,
            installed: true,
            peer_final: false,
            reference_failed: false,
        })
        .await
        .unwrap();
    r.invocation.id = "6".into();
    r.invocation.command_name = "uninstall".into();
    assert_eq!(commands.execute(&r).await.unwrap().enabled, Some(false));
    let current = turn("18500000000000000001", &channel.channel_id);
    assert_eq!(store.recent(&current, 20).await.unwrap().len(), 1);
    assert!(store.matches(&current).await.unwrap());
    let mut auto = current.clone();
    auto.trigger = Trigger::Installed;
    assert!(!store.matches(&auto).await.unwrap());
    let mut changed = channel.clone();
    changed.adult = true;
    changed.observed_at = now() + 1000;
    store.observe(changed.clone()).await.unwrap();
    assert!(!store.matches(&current).await.unwrap());
    let mut new = current.clone();
    new.scope = store.scope(&channel.channel_id).await.unwrap().unwrap();
    assert!(store.recent(&new, 20).await.unwrap().is_empty());
    // Duplicate old gateway event cannot reset age epoch or revive the original input.
    journal
        .append(Entry::Incoming {
            turn: old,
            eligible: true,
            installed: false,
            peer_final: false,
            reference_failed: false,
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .scope(&channel.channel_id)
            .await
            .unwrap()
            .unwrap()
            .epoch,
        1
    );
    let mut stale = current;
    stale.id = "18500000000000000002".into();
    stale.message.id = stale.id.clone();
    journal
        .append(Entry::Incoming {
            turn: stale.clone(),
            eligible: true,
            installed: false,
            peer_final: false,
            reference_failed: false,
        })
        .await
        .unwrap();
    assert_eq!(
        store.turn(&stale.id).await.unwrap().unwrap().state,
        "skipped"
    );
}
#[tokio::test]
async fn restart_recovery_journal_replay_and_exactly_once_receipts() {
    let dir = tempdir();
    let path = dir.path().join("yakuma.duckdb");
    let inbox = dir.path().join("inbox");
    let t = turn("18500000000000000001", "333000000000000002");
    {
        let store = Store::open(Database::Duckdb(path.clone())).await.unwrap();
        let journal = Journal::open(inbox.clone(), store.clone()).await.unwrap();
        journal
            .append(Entry::Incoming {
                turn: t.clone(),
                eligible: true,
                installed: false,
                peer_final: false,
                reference_failed: false,
            })
            .await
            .unwrap();
        store.claim(&t.id).await.unwrap();
        let entry = Entry::Audit {
            id: t.id.clone(),
            command: false,
            event: Audit::new(
                "answer",
                "received",
                json!({"model":"grok-4.7","usage":{"input_tokens":100,"input_tokens_details":{"cached_tokens":30},"output_tokens":50}}),
            ),
        };
        store
            .apply("same-receipt".into(), entry.clone())
            .await
            .unwrap();
        store.apply("same-receipt".into(), entry).await.unwrap();
        assert_eq!(
            store
                .records("audit")
                .await
                .unwrap()
                .iter()
                .filter(|v| v["event"]["stage"] == "answer")
                .count(),
            1
        );
    }
    {
        let store = Store::open(Database::Duckdb(path.clone())).await.unwrap();
        store.recover().await.unwrap();
        let recovered = store.turn(&t.id).await.unwrap().unwrap();
        assert_eq!(recovered.state, "ready");
        assert_eq!(recovered.reply.as_deref(), Some(TEMPORARY_ERROR));
        // A durable unapplied spool record is replayed on open; abandoned .tmp is removed.
        let id = uuid::Uuid::new_v4();
        let name = format!("{:020}-{id}.json", 1);
        let entry = Entry::Thinking {
            id: t.id.clone(),
            outcome: "posted".into(),
            message_id: Some("thinking-id".into()),
        };
        std::fs::write(inbox.join(&name), serde_json::to_vec(&entry).unwrap()).unwrap();
        std::fs::write(inbox.join(format!("{name}.tmp")), b"partial").unwrap();
        let _journal = Journal::open(inbox.clone(), store.clone()).await.unwrap();
        assert_eq!(
            store
                .turn(&t.id)
                .await
                .unwrap()
                .unwrap()
                .thinking_id
                .as_deref(),
            Some("thinking-id")
        );
        assert_eq!(std::fs::read_dir(inbox).unwrap().count(), 0);
    }
}
#[test]
fn command_definitions_and_unicode_chunks_match_reference() {
    let c = registration(true);
    assert_eq!(
        c.iter()
            .map(|v| v["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![
            "install",
            "uninstall",
            "remember",
            "help",
            "author",
            "usage",
            "catchup"
        ]
    );
    assert_eq!(c[0]["default_member_permissions"], "16");
    assert_eq!(c[2]["default_member_permissions"], serde_json::Value::Null);
    assert_eq!(c[2]["contexts"], json!([0, 1]));
    assert_eq!(c[2]["options"][0]["max_length"], 6000);
    assert!(
        registration(false)
            .iter()
            .all(|v| v.get("contexts").is_none())
    );
    let chunks = split_memory(&"😀".repeat(1500));
    assert_eq!(
        chunks.iter().map(|s| s.chars().count()).collect::<Vec<_>>(),
        vec![700, 700, 300]
    );
    assert!(!chunks.join("").contains('�'));
    assert!(split_memory(" \n ").is_empty());
}
#[tokio::test]
async fn plain_dm_scope_admission_can_be_tested_without_discord_or_generation() {
    // The transport's early DM gate is tested separately; command denial must remain independent of admin permissions.
    let (_dir, store, journal) = store().await;
    let commands = Commands {
        config: Arc::new(config()),
        store: store.clone(),
        journal,
        embedder: Some(Arc::new(FakeEmbeddings::default())),
        catchup: None,
    };
    let mut r = request("dm-denied", "remember", None, OTHER, Some("資料"));
    r.manage_channels = true;
    assert_eq!(
        commands.execute(&r).await.unwrap().code,
        "memory_user_not_allowed"
    );
    assert!(store.records("manual").await.unwrap().is_empty());
    let _unused_services_type: Option<Services> = None;
}

#[tokio::test]
async fn peer_edit_and_legacy_rows_cannot_cross_the_age_boundary() {
    let (dir, store, journal) = store().await;
    let mut t = turn("18500000000000000001", "333000000000000010");
    t.scope.adult = true;
    t.message.text = THINKING.into();
    t.message.author_id = PEER.into();
    t.message.is_bot = true;
    t.peer_pending = true;
    journal
        .append(Entry::Incoming {
            turn: t.clone(),
            eligible: false,
            installed: true,
            peer_final: false,
            reference_failed: false,
        })
        .await
        .unwrap();

    let mut safe = t.scope.clone();
    safe.adult = false;
    safe.observed_at = t.message.created_at + 100;
    let safe = store.observe(safe).await.unwrap();
    let next = Turn {
        scope: safe.clone(),
        ..turn("18500000000000000002", &safe.channel_id)
    };
    t.scope = safe.clone();
    t.peer_pending = false;
    t.message.text = "old-scope fixture".into();
    journal
        .append(Entry::Incoming {
            turn: t.clone(),
            eligible: true,
            installed: true,
            peer_final: true,
            reference_failed: false,
        })
        .await
        .unwrap();

    assert_eq!(store.turn(&t.id).await.unwrap().unwrap().state, "skipped");
    assert!(store.recent(&next, 20).await.unwrap().is_empty());
    drop(journal);
    drop(store);

    // Simulate the old bug on disk without changing the original timestamp.
    let path = dir.path().join("yakuma.duckdb");
    let db = duckdb::Connection::open(&path).unwrap();
    db.execute(
        "UPDATE yakuma_records SET epoch=? WHERE namespace='message' AND id=?",
        duckdb::params![safe.epoch, t.id],
    )
    .unwrap();
    drop(db);
    let store = Store::open(Database::Duckdb(path)).await.unwrap();
    assert!(store.recent(&next, 20).await.unwrap().is_empty());
}

#[tokio::test]
async fn usage_with_missing_response_data_reports_only_known_counts() {
    let (_dir, store, journal) = store().await;
    let commands = Commands {
        config: Arc::new(config()),
        store,
        journal: journal.clone(),
        embedder: None,
        catchup: None,
    };
    let channel = scope("333000000000000010");
    let mut expected = request("1", "usage", Some(channel), USER, None);

    for (n, data) in [
        json!({"status":"completed","usage":null}),
        json!({"usage":{"input_tokens":12,"output_tokens":3}}),
    ]
    .into_iter()
    .enumerate()
    {
        let mut event = Audit::new("answer", "received", data);
        event.route_id = Some("xai".into());
        event.requested_model = Some("grok-4.7".into());
        event.endpoint = Some("https://api.x.ai/v1".into());
        journal.sink("turn", false).record(event).await.unwrap();

        expected.invocation.id = (n + 1).to_string();
        let reply = commands.execute(&expected).await.unwrap().reply.unwrap();
        assert!(reply.contains("無法估算費用"));
        assert!(!reply.contains("累積費用估算"));
        if n == 0 {
            assert!(reply.contains("用量未知"));
        } else {
            assert!(reply.contains("已知輸入 12"));
        }
    }
}

#[tokio::test]
async fn rate_limited_answer_retries_the_existing_thinking_message() {
    use discord_yakuma::{app::Worker, conversation::Conversation, discord::Gateway};

    let (_dir, store, journal) = store().await;
    let t = turn("18500000000000000001", "333000000000000010");
    let discord = Arc::new(FakeDiscord {
        limit_first_edit: true,
        ..FakeDiscord::with_scope(t.scope.clone())
    });
    let context = discord_yakuma::context::ConversationContext {
        store: store.clone(),
        discord: discord.clone(),
        embedder: None,
        image_reader: None,
        min_similarity: 0.7,
        limits: config().limits,
    };
    let worker = Worker {
        store: store.clone(),
        journal: journal.clone(),
        discord: discord.clone(),
        context,
        conversation: Arc::new(Conversation {
            model: Arc::new(Scripted::new(vec![])),
            search: None,
            memory: None,
        }),
        peers: peers(),
    };
    journal
        .append(Entry::Incoming {
            turn: t.clone(),
            eligible: true,
            installed: false,
            peer_final: false,
            reference_failed: false,
        })
        .await
        .unwrap();
    store.claim(&t.id).await.unwrap();
    let placeholder = discord
        .send(&t.scope.channel_id, &t.id, THINKING)
        .await
        .unwrap();
    journal
        .commit(Entry::Thinking {
            id: t.id.clone(),
            outcome: "posted".into(),
            message_id: Some(placeholder.id.clone()),
        })
        .await
        .unwrap();
    journal
        .commit(Entry::Finish {
            id: t.id.clone(),
            outcome: "answered".into(),
            reply: Some("完成".into()),
            reason: None,
        })
        .await
        .unwrap();

    tokio::time::pause();
    let before_retry = tokio::time::Instant::now();
    worker.process(&t.id).await.unwrap();
    assert!(before_retry.elapsed() >= std::time::Duration::from_secs(8));
    assert_eq!(store.turn(&t.id).await.unwrap().unwrap().state, "sent");
    assert_eq!(discord.edits.load(Ordering::SeqCst), 2);
    assert_eq!(discord.sends.load(Ordering::SeqCst), 1);
    assert_eq!(
        discord.messages.lock().unwrap()[&placeholder.id].text,
        "完成"
    );
}

#[cfg(unix)]
#[test]
fn duckdb_migrate_accepts_bare_path_and_preserves_existing_parent_mode() {
    use std::{os::unix::fs::PermissionsExt, process::Command};

    let dir = tempdir();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o750)).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_discord-yakuma"))
        .current_dir(dir.path())
        .env_clear()
        .env("DISCORD_TOKEN", "fixture")
        .env("XAI_API_KEY", "fixture")
        .env("DUCKDB_PATH", "yakuma.duckdb")
        .arg("migrate")
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    assert_eq!(
        std::fs::metadata(dir.path().join("yakuma.duckdb"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );

    let output = Command::new(env!("CARGO_BIN_EXE_discord-yakuma"))
        .current_dir(dir.path())
        .env_clear()
        .env("DISCORD_TOKEN", "fixture")
        .env("XAI_API_KEY", "fixture")
        .env("DUCKDB_PATH", dir.path().join("nested.duckdb"))
        .arg("migrate")
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output);
    assert_eq!(
        std::fs::metadata(dir.path()).unwrap().permissions().mode() & 0o777,
        0o750
    );
}
