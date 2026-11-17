use crate::{
    config::ConversationLimits,
    discord::Gateway,
    journal::AuditSink,
    model::{Embeddings, ModelError, ScopeGuard},
    presentation::{runaway, without_bot_mention},
    store::{Store, snowflake_lt},
    tools::{ImageReader, eligible_image},
    types::*,
};
use anyhow::Result;
use serde_json::{Value, json};
use std::sync::Arc;
pub fn context_message(m: &Message, bot: &str, current: bool) -> Value {
    let mut v = json!({"id":m.id,"referenceId":m.reference_id,"author":cut_utf16(&m.author,100),"authorId":m.author_id,"isBot":m.is_bot || m.role=="assistant","role":m.role,"text":cut_utf16(&without_bot_mention(&m.text,bot),if current{4000}else{700})});
    if let Some(ocr) = &m.ocr {
        v["imageText"] = json!(cut_utf16(ocr, if current { 2400 } else { 700 }));
    }
    if !m.attachments.is_empty() {
        v["attachmentCount"] = json!(m.attachments.len());
    }
    v
}
fn usable(m: &Message) -> bool {
    !(m.is_bot || m.role == "assistant") || m.text != THINKING && !runaway(&m.text)
}
#[derive(Clone)]
pub struct ConversationContext {
    pub store: Store,
    pub discord: Arc<dyn Gateway>,
    pub embedder: Option<Arc<dyn Embeddings>>,
    pub image_reader: Option<Arc<dyn ImageReader>>,
    pub min_similarity: f64,
    pub limits: ConversationLimits,
}
impl ConversationContext {
    async fn recognize(&self, mut m: Message, audit: &dyn AuditSink) -> Result<Message> {
        if m.ocr.is_some() || m.attachments.is_empty() {
            return Ok(m);
        }
        let Some(reader) = &self.image_reader else {
            audit
                .record(Audit::new("ocr", "disabled", Value::Null))
                .await?;
            return Ok(m);
        };
        let images: Vec<_> = m
            .attachments
            .iter()
            .filter(|a| eligible_image(a))
            .take(self.limits.ocr_attachments)
            .collect();
        if images.is_empty() {
            audit
                .record(Audit::new("ocr", "unsupported", Value::Null))
                .await?;
            return Ok(m);
        }
        let mut out = vec![];
        let mut failed = false;
        for image in images {
            audit
                .record(Audit::new(
                    "ocr",
                    "started",
                    json!({"attachmentId":image.id}),
                ))
                .await?;
            match reader.read(image).await {
                Ok(text) => {
                    audit
                        .record(Audit::new(
                            "ocr",
                            if text.is_empty() { "empty" } else { "received" },
                            json!({"attachmentId":image.id,"text":text}),
                        ))
                        .await?;
                    if !text.is_empty() {
                        out.push(text);
                    }
                }
                Err(_) => {
                    failed = true;
                    audit
                        .record(Audit::new(
                            "ocr",
                            "failed",
                            json!({"attachmentId":image.id}),
                        ))
                        .await?;
                }
            }
        }
        let text = out.join("\n");
        if !text.is_empty() || !failed {
            self.store.save_ocr(m.id.clone(), text.clone()).await?;
            m.ocr = Some(text);
        }
        Ok(m)
    }
    pub async fn build(
        &self,
        t: &Turn,
        audit: &dyn AuditSink,
        guard: &dyn ScopeGuard,
    ) -> Result<Value> {
        let mut recent = self
            .store
            .recent(t, self.limits.history_messages)
            .await?
            .into_iter()
            .filter(usable)
            .collect::<Vec<_>>();
        if (!t.message.is_bot && t.trigger != Trigger::Installed)
            || recent.len() < self.limits.history_messages
        {
            audit
                .record(Audit::new("discord_history", "started", Value::Null))
                .await?;
            match self
                .discord
                .history(&t.scope.channel_id, &t.id, self.limits.history_messages)
                .await
            {
                Ok(fetched) => {
                    let count = fetched.len();
                    let known: std::collections::HashSet<_> =
                        recent.iter().map(|m| m.id.clone()).collect();
                    for m in fetched.into_iter().filter(|m| {
                        usable(m)
                            && snowflake_lt(&m.id, &t.id)
                            && t.scope.history_after.is_none_or(|a| m.created_at >= a)
                    }) {
                        if !recent.iter().any(|x| x.id == m.id) {
                            recent.push(m);
                        }
                    }
                    recent.sort_by(|a, b| b.id.len().cmp(&a.id.len()).then(b.id.cmp(&a.id)));
                    recent.truncate(self.limits.history_messages);
                    let backfilled: Vec<_> = recent
                        .iter()
                        .filter(|m| !known.contains(&m.id))
                        .cloned()
                        .collect();
                    self.store
                        .save_context(t.scope.clone(), backfilled.clone())
                        .await?;
                    audit.record(Audit::new("discord_history","received",json!({"usedIds":backfilled.iter().map(|m|&m.id).collect::<Vec<_>>(),"returnedCount":count}))).await?;
                }
                Err(_) => {
                    audit
                        .record(Audit::new("discord_history", "failed", Value::Null))
                        .await?
                }
            }
        }
        let current = self.recognize(t.message.clone(), audit).await?;
        for m in &mut recent {
            if Some(&m.id) == current.reference_id.as_ref() {
                *m = self.recognize(m.clone(), audit).await?;
            }
        }
        self.index(t, &current, &recent, audit, guard).await?;
        recent.sort_by(|a, b| a.id.len().cmp(&b.id.len()).then(a.id.cmp(&b.id)));
        let history: Vec<_> = recent
            .iter()
            .map(|m| context_message(m, self.discord.bot_id(), false))
            .collect();
        audit.record(Audit::new("context","assembled",json!({"recentIds":recent.iter().map(|m|&m.id).collect::<Vec<_>>(),"memoryIds":[],"history":history}))).await?;
        Ok(
            json!({"self":{"id":self.discord.bot_id()},"conversation":t.scope.key(),"current":context_message(&current,self.discord.bot_id(),true),"history":history}),
        )
    }
    async fn index(
        &self,
        t: &Turn,
        current: &Message,
        recent: &[Message],
        audit: &dyn AuditSink,
        guard: &dyn ScopeGuard,
    ) -> Result<()> {
        let Some(emb) = &self.embedder else {
            return Ok(());
        };
        let text = |m: &Message| {
            cut_utf16(
                &[
                    without_bot_mention(&m.text, self.discord.bot_id()),
                    m.ocr.clone().unwrap_or_default(),
                ]
                .into_iter()
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join("\n"),
                2400,
            )
        };
        let query = text(current);
        if query.is_empty() {
            return Ok(());
        }
        audit
            .record(Audit::new("memory_index", "started", Value::Null))
            .await?;
        let missing = self
            .store
            .missing_vectors(
                emb.key().into(),
                recent.iter().map(|m| m.id.clone()).collect(),
            )
            .await?;
        let mut batch = vec![(current.id.clone(), query)];
        batch.extend(
            recent
                .iter()
                .filter(|m| missing.contains(&m.id))
                .map(|m| (m.id.clone(), text(m)))
                .filter(|(_, text)| !text.is_empty()),
        );
        guard.check().await?;
        match emb
            .encode(
                &batch.iter().map(|(_, s)| s.clone()).collect::<Vec<_>>(),
                audit,
            )
            .await
        {
            Ok(vectors) => {
                guard.check().await?;
                self.store
                    .save_vectors(
                        t.scope.clone(),
                        emb.key().into(),
                        batch
                            .iter()
                            .enumerate()
                            .map(|(i, (id, _))| (id.clone(), vectors[i].clone()))
                            .collect(),
                    )
                    .await?;
                audit
                    .record(Audit::new(
                        "memory_index",
                        "received",
                        json!({"messageIds":batch.iter().map(|(id,_)|id).collect::<Vec<_>>()}),
                    ))
                    .await?;
            }
            Err(e) if e.is::<ModelError>() => {
                audit
                    .record(Audit::new("memory_index", "degraded", Value::Null))
                    .await?
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }
    pub async fn search_memory(
        &self,
        t: &Turn,
        context: &Value,
        query: &str,
        audit: &dyn AuditSink,
        guard: &dyn ScopeGuard,
    ) -> Result<Option<Value>> {
        let Some(emb) = &self.embedder else {
            return Ok(None);
        };
        let query = cut_utf16(query.trim(), 240);
        if query.is_empty() {
            return Ok(None);
        }
        guard.check().await?;
        audit
            .record(Audit::new(
                "memory",
                "started",
                json!({"query":query,"minSimilarity":self.min_similarity}),
            ))
            .await?;
        let vector = match emb.encode(&[query], audit).await {
            Ok(v) => v[0].clone(),
            Err(e) if e.is::<ModelError>() => {
                audit
                    .record(Audit::new("memory", "degraded", Value::Null))
                    .await?;
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        guard.check().await?;
        let history = context["history"].as_array().cloned().unwrap_or_default();
        let mut excluded = vec![t.id.clone()];
        excluded.extend(
            history
                .iter()
                .filter_map(|v| v["id"].as_str().map(str::to_owned)),
        );
        let older = history
            .first()
            .and_then(|v| v["id"].as_str())
            .unwrap_or(&t.id)
            .to_owned();
        let matches = match self
            .store
            .search(
                t,
                emb.key().into(),
                vector,
                older,
                excluded,
                self.min_similarity,
                self.limits.memory_results,
            )
            .await
        {
            Ok(m) => m,
            Err(_) => {
                audit
                    .record(Audit::new("memory", "failed", Value::Null))
                    .await?;
                return Ok(None);
            }
        };
        let matches: Vec<_> = matches
            .into_iter()
            .filter(|m| m.message.as_ref().is_none_or(usable))
            .collect();
        audit
            .record(Audit::new(
                "memory",
                if matches.is_empty() {
                    "empty"
                } else {
                    "received"
                },
                json!({"messageIds":matches.iter().map(|m|&m.id).collect::<Vec<_>>()}),
            ))
            .await?;
        if matches.is_empty() {
            return Ok(None);
        }
        let mut out = context.clone();
        let mut hist = history;
        let mut knowledge = vec![];
        for m in &matches {
            if let Some(m) = &m.message {
                hist.push(context_message(m, self.discord.bot_id(), false));
            } else {
                knowledge.push(json!({"id":m.id,"text":m.text}));
            }
        }
        hist.sort_by(|a, b| {
            let a = a["id"].as_str().unwrap_or("");
            let b = b["id"].as_str().unwrap_or("");
            a.len().cmp(&b.len()).then(a.cmp(b))
        });
        out["history"] = json!(hist);
        if !knowledge.is_empty() {
            out["knowledge"] = json!(knowledge);
        }
        audit.record(Audit::new("context","assembled",json!({"history":out["history"],"knowledge":out.get("knowledge"),"memoryIds":matches.iter().map(|m|&m.id).collect::<Vec<_>>()}))).await?;
        Ok(Some(out))
    }
}
