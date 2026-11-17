mod common;
use discord_yakuma::scheduler::{
    ACTIVE_LIMIT, Completion, NEW_KEY_RESERVE, QUEUE_LIMIT, Rejected, Scheduler,
};
use futures_util::FutureExt;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc};

#[tokio::test]
async fn eight_active_ninth_queued_and_admission_is_bounded() {
    let scheduler = Scheduler::new();
    let gate = Arc::new(Semaphore::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let (started_tx, mut started) = mpsc::channel(80);
    let mut tickets = vec![];
    for n in 0..ACTIVE_LIMIT + QUEUE_LIMIT {
        let gate = gate.clone();
        let active = active.clone();
        let peak = peak.clone();
        let tx = started_tx.clone();
        tickets.push(
            scheduler
                .submit(
                    format!("channel:{n}"),
                    Duration::from_secs(5),
                    async move {
                        let n = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(n, Ordering::SeqCst);
                        tx.send(()).await.unwrap();
                        let _permit = gate.acquire().await.unwrap();
                        active.fetch_sub(1, Ordering::SeqCst);
                        Ok(())
                    }
                    .boxed(),
                )
                .unwrap(),
        );
    }
    for _ in 0..8 {
        tokio::time::timeout(Duration::from_secs(2), started.recv())
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(active.load(Ordering::SeqCst), 8);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), started.recv())
            .await
            .is_err(),
        "ninth cannot start while eight are active"
    );
    assert_eq!(
        scheduler
            .submit(
                "overflow".into(),
                Duration::from_secs(1),
                async { Ok(()) }.boxed()
            )
            .err(),
        Some(Rejected::Busy)
    );
    gate.add_permits(72);
    for t in tickets {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), t.done)
                .await
                .unwrap()
                .unwrap(),
            Completion::Finished
        );
    }
    tokio::task::yield_now().await;
    assert_eq!(peak.load(Ordering::SeqCst), 8);
    assert_eq!(scheduler.available(), 72);
    scheduler.shutdown();
}
#[tokio::test]
async fn shared_channel_history_is_fifo_across_users_and_other_channel_progresses() {
    let scheduler = Scheduler::new();
    let gate = Arc::new(Semaphore::new(0));
    let order = Arc::new(tokio::sync::Mutex::new(vec![]));
    let a = common::turn("1", "333000000000000002");
    let mut b = a.clone();
    b.message.author_id = common::OTHER.into();
    assert_eq!(
        a.scope.key(),
        b.scope.key(),
        "the actual history lane is NOT user-scoped"
    );
    let key = a.scope.key();
    let o = order.clone();
    let g = gate.clone();
    let first = scheduler
        .submit(
            key.clone(),
            Duration::from_secs(2),
            async move {
                o.lock().await.push(1);
                let _p = g.acquire().await.unwrap();
                o.lock().await.push(2);
                Ok(())
            }
            .boxed(),
        )
        .unwrap();
    let o = order.clone();
    let second = scheduler
        .submit(
            key,
            Duration::from_secs(2),
            async move {
                o.lock().await.push(3);
                Ok(())
            }
            .boxed(),
        )
        .unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let independent = scheduler
        .submit(
            "channel:another".into(),
            Duration::from_secs(2),
            async move {
                tx.send(()).unwrap();
                Ok(())
            }
            .boxed(),
        )
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*order.lock().await, vec![1]);
    gate.add_permits(1);
    assert_eq!(first.done.await.unwrap(), Completion::Finished);
    assert_eq!(second.done.await.unwrap(), Completion::Finished);
    assert_eq!(independent.done.await.unwrap(), Completion::Finished);
    assert_eq!(*order.lock().await, vec![1, 2, 3]);
    scheduler.shutdown();
}
#[tokio::test]
async fn cancellation_timeout_error_and_panic_release_global_and_lane_permits() {
    let scheduler = Scheduler::new();
    let cancelled = scheduler
        .submit(
            "same".into(),
            Duration::from_secs(10),
            async {
                std::future::pending::<()>().await;
                Ok(())
            }
            .boxed(),
        )
        .unwrap();
    cancelled.cancel.cancel();
    assert_eq!(cancelled.done.await.unwrap(), Completion::Cancelled);
    let timeout = scheduler
        .submit(
            "same".into(),
            Duration::from_millis(10),
            async {
                std::future::pending::<()>().await;
                Ok(())
            }
            .boxed(),
        )
        .unwrap();
    assert_eq!(timeout.done.await.unwrap(), Completion::TimedOut);
    let error = scheduler
        .submit(
            "same".into(),
            Duration::from_secs(1),
            async { anyhow::bail!("mock failure") }.boxed(),
        )
        .unwrap();
    assert_eq!(error.done.await.unwrap(), Completion::Failed);
    let panic = scheduler
        .submit(
            "same".into(),
            Duration::from_secs(1),
            async {
                panic!("mock panic");
                #[allow(unreachable_code)]
                Ok(())
            }
            .boxed(),
        )
        .unwrap();
    assert_eq!(panic.done.await.unwrap(), Completion::Failed);
    let success = scheduler
        .submit(
            "same".into(),
            Duration::from_secs(1),
            async { Ok(()) }.boxed(),
        )
        .unwrap();
    assert_eq!(success.done.await.unwrap(), Completion::Finished);
    tokio::task::yield_now().await;
    assert_eq!(scheduler.available(), 72);
    scheduler.shutdown();
    assert_eq!(
        scheduler
            .submit(
                "closed".into(),
                Duration::from_secs(1),
                async { Ok(()) }.boxed()
            )
            .err(),
        Some(Rejected::Closed)
    );
}
#[tokio::test]
async fn shutdown_cancels_active_and_queued_without_leaks() {
    let scheduler = Scheduler::new();
    let mut tickets = vec![];
    for _ in 0..ACTIVE_LIMIT + QUEUE_LIMIT - NEW_KEY_RESERVE {
        tickets.push(
            scheduler
                .submit(
                    "same".into(),
                    Duration::from_secs(60),
                    async {
                        std::future::pending::<()>().await;
                        Ok(())
                    }
                    .boxed(),
                )
                .unwrap(),
        );
    }
    scheduler.shutdown();
    for ticket in tickets {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), ticket.done)
                .await
                .unwrap()
                .unwrap(),
            Completion::Cancelled
        );
    }
    tokio::task::yield_now().await;
    assert_eq!(scheduler.available(), 72);
}

#[tokio::test]
async fn same_key_waiters_do_not_starve_a_new_distinct_key() {
    let scheduler = Scheduler::new();
    let gate = Arc::new(Semaphore::new(0));
    let mut same = vec![];
    let cap = ACTIVE_LIMIT + QUEUE_LIMIT - NEW_KEY_RESERVE;
    for _ in 0..cap {
        let gate = gate.clone();
        same.push(
            scheduler
                .submit(
                    "hog".into(),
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
    assert_eq!(
        scheduler
            .submit(
                "hog".into(),
                Duration::from_secs(1),
                async { Ok(()) }.boxed()
            )
            .err(),
        Some(Rejected::Busy),
        "same-key waiters must not consume reserved admission"
    );
    let started = Arc::new(tokio::sync::Notify::new());
    let wait = started.clone();
    let other = scheduler
        .submit(
            "channel:other".into(),
            Duration::from_secs(5),
            async move {
                wait.notify_one();
                Ok(())
            }
            .boxed(),
        )
        .expect("a new distinct key must still be admitted");
    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("new key should run in a free active slot");
    assert_eq!(other.done.await.unwrap(), Completion::Finished);
    let started = std::time::Instant::now();
    while scheduler.available() < NEW_KEY_RESERVE {
        if started.elapsed() > Duration::from_secs(2) {
            panic!("reserved permits were not released after the new key finished");
        }
        tokio::task::yield_now().await;
    }
    // Remaining reserved slots can still be filled by distinct keys; the 73rd distinct stays Busy.
    let mut extras = vec![];
    for n in 0..NEW_KEY_RESERVE {
        extras.push(
            scheduler
                .submit(
                    format!("channel:extra:{n}"),
                    Duration::from_secs(30),
                    async {
                        std::future::pending::<()>().await;
                        Ok(())
                    }
                    .boxed(),
                )
                .unwrap(),
        );
    }
    assert_eq!(scheduler.available(), 0);
    assert_eq!(
        scheduler
            .submit(
                "channel:overflow".into(),
                Duration::from_secs(1),
                async { Ok(()) }.boxed()
            )
            .err(),
        Some(Rejected::Busy)
    );
    gate.add_permits(cap);
    for t in same {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), t.done)
                .await
                .unwrap()
                .unwrap(),
            Completion::Finished
        );
    }
    scheduler.shutdown();
    for t in extras {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), t.done)
                .await
                .unwrap()
                .unwrap(),
            Completion::Cancelled
        );
    }
    tokio::task::yield_now().await;
    assert_eq!(scheduler.available(), 72);
}
