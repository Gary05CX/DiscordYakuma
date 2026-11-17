use crate::{
    commands::Commands,
    context::ConversationContext,
    conversation::{Conversation, ReplySignal},
    discord::{DeliveryRejected, Gateway, RateLimited},
    journal::{Journal, JournalError},
    model::{ModelError, ScopeGuard},
    store::Store,
    types::*,
};
use anyhow::{Context, Result};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const GENERATION_TIMEOUT: Duration = Duration::from_secs(600);
const DELIVERY_WINDOW: Duration = Duration::from_secs(60);
// Allow the delivery window and Discord scope checks after a slow generation.
pub(crate) const CHAT_JOB_TIMEOUT: Duration =
    GENERATION_TIMEOUT.saturating_add(Duration::from_secs(120));
#[derive(Debug)]
pub struct ScopeChanged;
impl std::fmt::Display for ScopeChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "scope_or_installation_changed")
    }
}
impl std::error::Error for ScopeChanged {}
#[derive(Clone)]
pub struct Worker {
    pub store: Store,
    pub journal: Journal,
    pub discord: Arc<dyn Gateway>,
    pub context: ConversationContext,
    pub conversation: Arc<Conversation>,
    pub peers: crate::config::Peers,
}
struct LiveGuard {
    worker: Worker,
    turn: Turn,
}
#[async_trait]
impl ScopeGuard for LiveGuard {
    async fn check(&self) -> Result<()> {
        let audit = self.worker.journal.sink(&self.turn.id, false);
        audit
            .record(Audit::new("channel_scope", "started", Value::Null))
            .await?;
        if !self.worker.current(&self.turn).await? {
            return Err(ScopeChanged.into());
        }
        audit
            .record(Audit::new("channel_scope", "confirmed", Value::Null))
            .await?;
        Ok(())
    }
}
struct ThinkingSignal {
    worker: Worker,
    turn: Turn,
    acknowledged: Arc<AtomicBool>,
}
#[async_trait]
impl ReplySignal for ThinkingSignal {
    async fn show(&self) -> Result<()> {
        LiveGuard {
            worker: self.worker.clone(),
            turn: self.turn.clone(),
        }
        .check()
        .await?;
        self.worker
            .journal
            .commit(Entry::Thinking {
                id: self.turn.id.clone(),
                outcome: "started".into(),
                message_id: None,
            })
            .await?;
        match self
            .worker
            .discord
            .send(&self.turn.scope.channel_id, &self.turn.id, THINKING)
            .await
        {
            Ok(m) => {
                self.worker
                    .journal
                    .commit(Entry::Thinking {
                        id: self.turn.id.clone(),
                        outcome: "posted".into(),
                        message_id: Some(m.id),
                    })
                    .await?;
                self.acknowledged.store(true, Ordering::SeqCst);
            }
            Err(e) => {
                let rejected = e.is::<DeliveryRejected>() || e.is::<RateLimited>();
                self.worker
                    .journal
                    .commit(Entry::Thinking {
                        id: self.turn.id.clone(),
                        outcome: if rejected { "rejected" } else { "uncertain" }.into(),
                        message_id: None,
                    })
                    .await?;
                self.acknowledged.store(!rejected, Ordering::SeqCst);
            }
        }
        Ok(())
    }
}
struct AlreadyShown;
#[async_trait]
impl ReplySignal for AlreadyShown {
    async fn show(&self) -> Result<()> {
        Ok(())
    }
}
impl Worker {
    pub async fn current(&self, t: &Turn) -> Result<bool> {
        if !self.store.matches(t).await? {
            return Ok(false);
        }
        let Some(observed) = self.discord.inspect(&t.scope).await? else {
            return Ok(false);
        };
        if observed.adult != t.scope.adult {
            self.journal
                .commit(Entry::Channel { scope: observed })
                .await?;
            return Ok(false);
        }
        self.store.matches(t).await
    }
    pub async fn process(&self, id: &str) -> Result<()> {
        let Some(t) = self.store.claim(id).await.context(JournalError)? else {
            return Ok(());
        };
        if t.state == "processing" {
            // A turn deadline encloses context, tools, generation and audit; outer scheduler also bounds shutdown.
            match tokio::time::timeout(GENERATION_TIMEOUT, self.generate(&t)).await {
                Ok(result) => result?,
                Err(_) => {
                    let latest = self
                        .store
                        .turn(id)
                        .await
                        .context(JournalError)?
                        .unwrap_or(t.clone());
                    self.journal
                        .commit(Entry::Finish {
                            id: id.into(),
                            outcome: "failed".into(),
                            reply: (!t.automatic() || latest.thinking_started_at.is_some())
                                .then(|| TEMPORARY_ERROR.into()),
                            reason: Some("turn_timeout".into()),
                        })
                        .await?;
                }
            }
        }
        for _ in 0..2 {
            let Some(latest) = self.store.turn(id).await.context(JournalError)? else {
                break;
            };
            if !["ready", "sending"].contains(&latest.state.as_str()) {
                break;
            }
            self.deliver(latest).await?;
        }
        Ok(())
    }
    async fn generate(&self, t: &Turn) -> Result<()> {
        let audit = self.journal.sink(&t.id, false);
        let guard = LiveGuard {
            worker: self.clone(),
            turn: t.clone(),
        };
        let acknowledged = Arc::new(AtomicBool::new(false));
        let signal = ThinkingSignal {
            worker: self.clone(),
            turn: t.clone(),
            acknowledged: acknowledged.clone(),
        };
        let work = async {
            guard.check().await?;
            if t.message.is_bot {
                let (allowed, reason) = self.store.peer_claim(t, self.peers.clone()).await?;
                audit
                    .record(Audit::new(
                        "peer_gate",
                        if allowed { "allowed" } else { "blocked" },
                        json!({"reason":reason}),
                    ))
                    .await?;
                if !allowed {
                    audit
                        .record(Audit::new("decision", "skip", json!({"reason":reason})))
                        .await?;
                    return Ok(crate::conversation::Outcome {
                        outcome: "skipped".into(),
                        reply: None,
                    });
                }
            }
            if !t.automatic() {
                signal.show().await?;
            }
            let context = self.context.build(t, &*audit, &guard).await?;
            self.conversation
                .run(
                    t,
                    context,
                    &*audit,
                    &guard,
                    if t.automatic() {
                        &signal
                    } else {
                        &AlreadyShown
                    },
                )
                .await
        }
        .await;
        match work {
            Ok(result) => {
                self.journal
                    .commit(Entry::Finish {
                        id: t.id.clone(),
                        outcome: result.outcome,
                        reply: result.reply,
                        reason: None,
                    })
                    .await
            }
            Err(e) if e.is::<JournalError>() => Err(e),
            Err(e) => {
                self.journal
                    .commit(Entry::Finish {
                        id: t.id.clone(),
                        outcome: "failed".into(),
                        reply: (!e.is::<ScopeChanged>()
                            && (!t.automatic() || acknowledged.load(Ordering::SeqCst)))
                        .then(|| TEMPORARY_ERROR.into()),
                        reason: Some(if e.is::<ScopeChanged>() {
                            "scope_or_installation_changed".into()
                        } else if let Some(e) = e.downcast_ref::<ModelError>() {
                            e.stage.clone()
                        } else {
                            "context_or_platform_failure".into()
                        }),
                    })
                    .await
            }
        }
    }
    async fn discard(&self, t: &Turn, thinking: Option<&str>) -> Result<()> {
        if let Some(id) = thinking {
            let outcome = match self.discord.discard_thinking(&t.scope.channel_id, id).await {
                Ok(true) => "discarded",
                Ok(false) => "discard_not_needed",
                Err(_) => "discard_failed",
            };
            self.journal
                .sink(&t.id, false)
                .record(Audit::new("thinking", outcome, json!({"messageId":id})))
                .await?;
        }
        Ok(())
    }
    pub async fn deliver(&self, t: Turn) -> Result<()> {
        let audit = self.journal.sink(&t.id, false);
        let mut thinking = t.thinking_id.clone();
        if thinking.is_none()
            && let Some(started) = t.thinking_started_at
        {
            match self
                .discord
                .find_thinking(&t.scope.channel_id, &t.id, started)
                .await
            {
                Ok(Some(id)) => {
                    self.journal
                        .commit(Entry::Thinking {
                            id: t.id.clone(),
                            outcome: "posted".into(),
                            message_id: Some(id.clone()),
                        })
                        .await?;
                    thinking = Some(id);
                }
                Ok(None) => {}
                Err(_) => {
                    audit
                        .record(Audit::new("thinking", "lookup_failed", Value::Null))
                        .await?
                }
            }
        }
        let uncertain =
            t.state == "sending" || t.thinking_started_at.is_some() && thinking.is_none();
        let failure = if uncertain {
            "delivery_unknown"
        } else {
            "delivery_failed"
        };
        let elapsed = |at: i64| Duration::from_millis(now().saturating_sub(at).max(0) as u64);
        let expired = |v: Option<i64>| v.is_some_and(|at| elapsed(at) >= DELIVERY_WINDOW);
        let nonce_expired =
            thinking.is_none() && (expired(t.thinking_started_at) || expired(t.send_started_at));
        let finish = |reason: &str| Entry::Delivery {
            id: t.id.clone(),
            outcome: failure.into(),
            message: None,
            reason: Some(reason.into()),
        };
        if t.send_attempts >= 2 || nonce_expired {
            self.discard(&t, thinking.as_deref()).await?;
            return self
                .journal
                .commit(finish("nonce_retry_expired_or_exhausted"))
                .await;
        }
        let Some(reply) = &t.reply else {
            self.discard(&t, thinking.as_deref()).await?;
            return self.journal.commit(finish("missing_reply")).await;
        };
        let current = self
            .store
            .start_sending(&t.id)
            .await
            .context(JournalError)?;
        let stage = if thinking.is_some() {
            "discord_edit"
        } else {
            "discord_send"
        };
        audit
            .record(Audit::new(
                stage,
                "started",
                json!({"nonce":t.id,"messageId":thinking,"attempts":current.send_attempts}),
            ))
            .await?;
        let in_scope = match self.current(&t).await {
            Ok(v) => v,
            Err(e) if e.is::<JournalError>() => return Err(e),
            Err(_) => {
                audit
                    .record(Audit::new("delivery_scope", "failed", Value::Null))
                    .await?;
                false
            }
        };
        if !in_scope || thinking.is_none() && expired(current.send_started_at) {
            self.discard(&t, thinking.as_deref()).await?;
            return self
                .journal
                .commit(finish("scope_or_nonce_changed_before_send"))
                .await;
        }
        let delivered = async {
            if let Some(id) = &thinking {
                return self.discord.edit(&t.scope.channel_id, id, reply).await;
            }
            let m = self.discord.send(&t.scope.channel_id, &t.id, reply).await?;
            if t.thinking_started_at.is_some() && m.text == THINKING {
                thinking = Some(m.id.clone());
                self.journal
                    .commit(Entry::Thinking {
                        id: t.id.clone(),
                        outcome: "posted".into(),
                        message_id: Some(m.id.clone()),
                    })
                    .await?;
                return self.discord.edit(&t.scope.channel_id, &m.id, reply).await;
            }
            Ok(m)
        }
        .await;
        match delivered {
            Ok(m) => {
                self.journal
                    .commit(Entry::Delivery {
                        id: t.id.clone(),
                        outcome: "sent".into(),
                        message: Some(m),
                        reason: None,
                    })
                    .await
            }
            Err(e) if e.is::<JournalError>() => Err(e),
            Err(e) if e.is::<RateLimited>() => {
                let delay = e
                    .downcast_ref::<RateLimited>()
                    .and_then(|limit| limit.retry_after);
                audit.record(Audit::new(
                    stage,
                    "rate_limited",
                    json!({"attempts":current.send_attempts,"retryAfterMs":delay.map(|d| d.as_millis())}),
                )).await?;
                let retry_since = if thinking.is_none() {
                    t.thinking_started_at.or(current.send_started_at)
                } else {
                    current.send_started_at
                };
                if current.send_attempts < 2
                    && let Some(delay) = delay
                    && retry_since
                        .is_some_and(|start| elapsed(start).saturating_add(delay) < DELIVERY_WINDOW)
                {
                    // The next delivery attempt reloads the turn and checks scope again.
                    tokio::time::sleep(delay).await;
                    return Ok(());
                }
                self.discard(&t, thinking.as_deref()).await?;
                self.journal
                    .commit(finish("discord_rate_limit_exhausted"))
                    .await
            }
            Err(e) if e.is::<DeliveryRejected>() => {
                self.discard(&t, thinking.as_deref()).await?;
                self.journal.commit(finish("discord_rejected")).await
            }
            Err(_) => {
                audit
                    .record(Audit::new(
                        stage,
                        "uncertain",
                        json!({"attempts":current.send_attempts}),
                    ))
                    .await?;
                if current.send_attempts >= 2 {
                    self.journal.commit(finish("nonce_retry_exhausted")).await?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Clone)]
pub struct Services {
    pub worker: Worker,
    pub commands: Commands,
}
impl Services {
    /// Persist eligible receipts before the conversation reaches the head of its lane.
    pub async fn record_incoming(
        &self,
        scope: Scope,
        message: Message,
        trigger: Option<Trigger>,
        installed: bool,
        peer_final: bool,
        reference_failed: bool,
    ) -> Result<Option<String>> {
        if !installed && trigger.is_none() {
            return Ok(None);
        }
        let peer_pending = message.is_bot && message.text == THINKING;
        let eligible = trigger.is_some() && !peer_pending;
        let t = Turn {
            id: message.id.clone(),
            scope,
            message,
            trigger: trigger.clone().unwrap_or(Trigger::Installed),
            state: "queued".into(),
            reply: None,
            thinking_id: None,
            thinking_started_at: None,
            send_started_at: None,
            send_attempts: 0,
            peer_pending,
        };
        let id = t.id.clone();
        self.worker
            .journal
            .append(Entry::Incoming {
                turn: t,
                eligible,
                installed,
                peer_final,
                reference_failed,
            })
            .await?;
        Ok(eligible.then_some(id))
    }
}
