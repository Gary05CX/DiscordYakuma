mod common;
use common::*;
use discord_yakuma::{
    app::{Services, Worker},
    commands::Commands,
    context::ConversationContext,
    conversation::Conversation,
    discord::DiscordRest,
    model::XaiModel,
    runtime::{
        Dispatcher, DmImportAction, IoProbe, allowlisted_dm_import, overflow_should_reply_busy,
    },
    scheduler::{ACTIVE_LIMIT, QUEUE_LIMIT, Scheduler},
    types::BUSY,
};
use futures_util::FutureExt;
use serde_json::{Value, json};
use std::{collections::HashSet, sync::Arc, time::Duration};
use tokio::sync::Semaphore;

const CHANNEL: &str = "333000000000000010";
const GUILD: &str = "333000000000000001";
const DM: &str = "444000000000000010";

fn rest() -> Arc<DiscordRest> {
    Arc::new(
        DiscordRest::new(
            "fixture-discord-not-a-credential".into(),
            BOT.into(),
            Default::default(),
        )
        .unwrap(),
    )
}

async fn harness(
    installed: HashSet<String>,
) -> (
    tempfile::TempDir,
    Dispatcher,
    Arc<IoProbe>,
    discord_yakuma::store::Store,
) {
    let (dir, store, journal) = store().await;
    let mut config = config();
    config.allowed_memory_users.insert(USER.into());
    let config = Arc::new(config);
    let rest = rest();
    let embedder = Arc::new(FakeEmbeddings::default());
    let context = ConversationContext {
        store: store.clone(),
        discord: rest.clone(),
        embedder: Some(embedder.clone()),
        image_reader: None,
        min_similarity: config.min_similarity,
        limits: config.limits.clone(),
    };
    let conversation = Arc::new(Conversation {
        model: Arc::new(XaiModel::new(config.routes.clone(), config.failover.clone()).unwrap()),
        search: None,
        memory: Some(context.clone()),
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
        config,
        store: store.clone(),
        journal,
        embedder: Some(embedder),
        catchup: Some(Arc::new(discord_yakuma::catchup::Catchup {
            discord: Arc::new(FakeDiscord::default()),
            conversation: Arc::new(Conversation {
                model: Arc::new(Scripted::new(vec![])),
                search: None,
                memory: None,
            }),
            peers: Default::default(),
            guards: Default::default(),
        })),
    };
    let probe = Arc::new(IoProbe::default());
    let dispatcher = Dispatcher::for_tests(
        Services { worker, commands },
        rest,
        installed,
        probe.clone(),
    );
    (dir, dispatcher, probe, store)
}

fn allowlisted_message(channel: &str, guild: Option<&str>, typ: Option<u64>, text: &str) -> Value {
    let mut data = json!({
        "id": "18500000000000000001",
        "type": 0,
        "channel_id": channel,
        "content": text,
        "author": {"id": USER, "username": "小明", "bot": false},
    });
    if let Some(g) = guild {
        data["guild_id"] = json!(g);
    }
    if let Some(ty) = typ {
        data["channel_type"] = json!(ty);
    }
    data
}

fn help_interaction() -> Value {
    json!({
        "type": 2,
        "id": "18500000000000000002",
        "token": "fixture-interaction-token",
        "application_id": "222000000000000099",
        "channel_id": CHANNEL,
        "guild_id": GUILD,
        "channel": {"id": CHANNEL, "type": 0, "guild_id": GUILD},
        "data": {"name": "help"},
        "member": {
            "user": {"id": USER, "username": "小明"},
            "nick": "管理員",
            "permissions": "24"
        },
        "app_permissions": "71624"
    })
}

async fn fill_scheduler(
    scheduler: &Scheduler,
    gate: Arc<Semaphore>,
) -> Vec<discord_yakuma::scheduler::Ticket> {
    let mut tickets = vec![];
    for n in 0..ACTIVE_LIMIT + QUEUE_LIMIT {
        let gate = gate.clone();
        tickets.push(
            scheduler
                .submit(
                    format!("channel:fill:{n}"),
                    Duration::from_secs(30),
                    async move {
                        let _permit = gate.acquire().await.unwrap();
                        Ok(())
                    }
                    .boxed(),
                )
                .unwrap(),
        );
    }
    tickets
}

async fn wait_until(mut ok: impl FnMut() -> bool, seconds: u64, label: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
    while !ok() {
        if tokio::time::Instant::now() >= deadline {
            panic!("{label}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn catchup_defers_publicly_edits_original_and_journals_no_reply() {
    let (_dir, mut dispatcher, probe, store) = harness(HashSet::new()).await;
    let mut interaction = help_interaction();
    interaction["data"]["name"] = json!("catchup");
    interaction["member"]["permissions"] = json!("66560");
    dispatcher.dispatch("INTERACTION_CREATE", interaction);
    wait_until(
        || !probe.edits.lock().unwrap().is_empty(),
        5,
        "catchup reply missing",
    )
    .await;
    assert!(!probe.defers.lock().unwrap()[0].2);
    assert!(probe.edits.lock().unwrap()[0].2.contains("沒有新訊息"));
    let saved = store.records("command").await.unwrap();
    assert_eq!(saved[0]["result"]["code"], "catchup_empty");
    assert_eq!(saved[0]["result"]["reply"], Value::Null);
    assert!(saved[0]["result"].get("public").is_none());
}

#[test]
fn type_3_group_dm_is_rejected_and_type_1_is_imported() {
    let allowed = HashSet::from([USER.to_owned()]);
    assert_eq!(
        allowlisted_dm_import(false, false, USER, &allowed, Some(3)),
        DmImportAction::Drop
    );
    assert_eq!(
        allowlisted_dm_import(false, false, USER, &allowed, Some(1)),
        DmImportAction::Import
    );
    assert_eq!(
        allowlisted_dm_import(false, false, USER, &allowed, None),
        DmImportAction::Lookup
    );
    assert_eq!(
        allowlisted_dm_import(false, false, OTHER, &allowed, Some(1)),
        DmImportAction::Drop
    );
    assert_eq!(
        allowlisted_dm_import(true, false, USER, &allowed, Some(1)),
        DmImportAction::NotDirectMessage
    );
}

#[test]
fn installed_ambient_overflow_is_not_silent() {
    assert!(overflow_should_reply_busy(false, false, false, true));
    assert!(overflow_should_reply_busy(false, true, false, false));
    assert!(!overflow_should_reply_busy(true, false, false, true));
    assert!(!overflow_should_reply_busy(false, false, false, false));
}

#[tokio::test]
async fn gateway_rejects_group_dm_but_imports_allowlisted_bot_dm() {
    let (_dir, mut dispatcher, probe, store) = harness(HashSet::new()).await;
    dispatcher.dispatch(
        "MESSAGE_CREATE",
        allowlisted_message(DM, None, Some(3), "群組私訊不應成為共用知識。"),
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(store.records("manual").await.unwrap().is_empty());
    assert!(probe.sends.lock().unwrap().is_empty());
    assert_eq!(dispatcher.scheduler().available(), 72);

    dispatcher.dispatch(
        "MESSAGE_CREATE",
        allowlisted_message(DM, None, Some(1), "營業時間是早上九時至下午六時。"),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while store.records("manual").await.unwrap().is_empty() {
        if tokio::time::Instant::now() >= deadline {
            panic!("type 1 allowlisted DM should be imported");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let records = store.records("manual").await.unwrap();
    assert_eq!(records.len(), 1);
    assert!(
        records[0]["text"]
            .as_str()
            .unwrap_or("")
            .contains("營業時間")
    );
    wait_until(
        || !probe.sends.lock().unwrap().is_empty(),
        2,
        "type 1 import should reply through the probe",
    )
    .await;
}
#[tokio::test]
async fn unauthorized_dm_is_dropped_before_submit() {
    let (_dir, mut dispatcher, probe, store) = harness(HashSet::new()).await;
    let mut data = allowlisted_message(DM, None, Some(1), "未授權不應寫入。");
    data["author"]["id"] = json!(OTHER);
    dispatcher.dispatch("MESSAGE_CREATE", data);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(store.records("manual").await.unwrap().is_empty());
    assert!(probe.sends.lock().unwrap().is_empty());
    assert_eq!(dispatcher.scheduler().available(), 72);
}

#[tokio::test]
async fn installed_ambient_overflow_sends_busy_and_skips_bot_authors() {
    let (_dir, mut dispatcher, probe, _store) = harness(HashSet::from([CHANNEL.into()])).await;
    let gate = Arc::new(Semaphore::new(0));
    let tickets = fill_scheduler(dispatcher.scheduler(), gate.clone()).await;
    dispatcher.dispatch(
        "MESSAGE_CREATE",
        allowlisted_message(CHANNEL, Some(GUILD), None, "已安裝頻道的一般訊息。"),
    );
    wait_until(
        || {
            probe
                .sends
                .lock()
                .unwrap()
                .iter()
                .any(|(_, _, text)| text == BUSY)
        },
        2,
        "installed ambient overflow must send BUSY",
    )
    .await;
    let mut bot = allowlisted_message(CHANNEL, Some(GUILD), None, "peer bot");
    bot["author"]["id"] = json!(PEER);
    bot["author"]["bot"] = json!(true);
    let before = probe.sends.lock().unwrap().len();
    dispatcher.dispatch("MESSAGE_CREATE", bot);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(probe.sends.lock().unwrap().len(), before);
    gate.add_permits(tickets.len());
    dispatcher.scheduler().shutdown();
}

#[tokio::test]
async fn control_exhaustion_still_defers_and_sends_busy_for_slash_commands() {
    let (_dir, mut dispatcher, probe, _store) = harness(HashSet::new()).await;
    let stuck = Arc::new(Semaphore::new(0));
    for _ in 0..16 {
        let stuck = stuck.clone();
        dispatcher.enqueue_control(Box::pin(async move {
            let _permit = stuck.acquire().await.unwrap();
            Ok(())
        }));
    }
    let gate = Arc::new(Semaphore::new(0));
    let tickets = fill_scheduler(dispatcher.scheduler(), gate.clone()).await;
    dispatcher.dispatch("INTERACTION_CREATE", help_interaction());
    wait_until(
        || !probe.defers.lock().unwrap().is_empty(),
        2,
        "slash command must still defer when the control pool is busy",
    )
    .await;
    wait_until(
        || {
            probe
                .edits
                .lock()
                .unwrap()
                .iter()
                .any(|(_, _, text)| text == BUSY)
        },
        3,
        "slash overflow must still post BUSY when the control pool is busy",
    )
    .await;
    stuck.add_permits(16);
    gate.add_permits(tickets.len());
    dispatcher.scheduler().shutdown();
}

#[tokio::test]
async fn control_queue_does_not_drop_work_when_saturated() {
    let (_dir, dispatcher, _probe, _store) = harness(HashSet::new()).await;
    let stuck = Arc::new(Semaphore::new(0));
    let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    for _ in 0..16 {
        let stuck = stuck.clone();
        dispatcher.enqueue_control(Box::pin(async move {
            let _permit = stuck.acquire().await.unwrap();
            Ok(())
        }));
    }
    let ran_flag = ran.clone();
    dispatcher.enqueue_control(Box::pin(async move {
        ran_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }));
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !ran.load(std::sync::atomic::Ordering::SeqCst),
        "seventeenth control task should wait, not run in a 17th permit"
    );
    stuck.add_permits(16);
    wait_until(
        || ran.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "queued control work must run after a permit is free",
    )
    .await;
}

#[tokio::test]
async fn queued_guild_message_and_authorized_dm_survive_a_restart() {
    use discord_yakuma::{config::Database, journal::Journal, store::Store};

    let (dir, mut dispatcher, _probe, store) = harness([CHANNEL.to_owned()].into()).await;
    let gate = Arc::new(Semaphore::new(0));
    let mut blockers = Vec::new();
    for key in [
        format!("channel:{GUILD}:{CHANNEL}"),
        format!("dm-import:{USER}"),
    ] {
        let gate = gate.clone();
        blockers.push(
            dispatcher
                .scheduler()
                .submit(
                    key,
                    Duration::from_secs(60),
                    Box::pin(async move {
                        let _permit = gate.acquire().await?;
                        Ok(())
                    }),
                )
                .unwrap(),
        );
    }

    dispatcher.dispatch(
        "CHANNEL_CREATE",
        json!({"id":CHANNEL,"guild_id":GUILD,"type":0,"nsfw":false}),
    );
    dispatcher.dispatch(
        "MESSAGE_CREATE",
        allowlisted_message(CHANNEL, Some(GUILD), Some(0), "guild fixture"),
    );
    dispatcher.dispatch(
        "MESSAGE_CREATE",
        allowlisted_message(DM, None, Some(1), "DM fixture"),
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if store.pending().await.unwrap().len() == 1
                && store.pending_dms().await.unwrap().len() == 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("receipts should persist before their lanes are free");

    dispatcher.scheduler().shutdown();
    for ticket in blockers {
        ticket.done.await.unwrap();
    }
    drop(dispatcher);
    drop(store);

    let store = Store::open(Database::Duckdb(dir.path().join("yakuma.duckdb")))
        .await
        .unwrap();
    let _journal = Journal::open(dir.path().join("inbox"), store.clone())
        .await
        .unwrap();
    store.recover().await.unwrap();
    assert_eq!(
        store.pending().await.unwrap()[0].message.text,
        "guild fixture"
    );
    assert_eq!(
        store.pending_dms().await.unwrap()[0].input_text.as_deref(),
        Some("DM fixture")
    );
}

#[tokio::test]
async fn expired_slash_command_gets_busy_and_has_no_late_side_effect() {
    let (_dir, mut dispatcher, probe, store) = harness(HashSet::new()).await;
    let gate = Arc::new(Semaphore::new(0));
    let hold = gate.clone();
    let key = format!("channel:{GUILD}:{CHANNEL}");
    dispatcher
        .scheduler()
        .submit(
            key.clone(),
            Duration::from_secs(3600),
            Box::pin(async move {
                let _permit = hold.acquire().await?;
                Ok(())
            }),
        )
        .unwrap();
    let mut interaction = help_interaction();
    interaction["data"]["name"] = json!("install");
    tokio::time::pause();
    dispatcher.dispatch("INTERACTION_CREATE", interaction);
    while probe.defers.lock().unwrap().is_empty() {
        tokio::task::yield_now().await;
    }

    tokio::time::advance(Duration::from_secs(15 * 60)).await;
    while probe.edits.lock().unwrap().is_empty() {
        tokio::task::yield_now().await;
    }
    assert_eq!(probe.edits.lock().unwrap()[0].2, BUSY);

    gate.add_permits(1);
    let barrier = dispatcher
        .scheduler()
        .submit(key, Duration::from_secs(10), Box::pin(async { Ok(()) }))
        .unwrap();
    barrier.done.await.unwrap();
    tokio::time::resume();
    assert!(store.records("command").await.unwrap().is_empty());
    assert!(store.scope(CHANNEL).await.unwrap().is_none());
}
