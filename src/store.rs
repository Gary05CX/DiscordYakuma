use crate::{
    config::{Database, Peers},
    types::*,
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

// One transaction queue per process. No operation can run inside another one's transaction.
enum Backend {
    Duck(duckdb::Connection),
    Pg(Option<Box<postgres::Client>>),
}
pub struct Engine {
    backend: Backend,
}
impl Drop for Engine {
    fn drop(&mut self) {
        let Backend::Pg(slot) = &mut self.backend else {
            return;
        };
        let Some(client) = slot.take() else {
            return;
        };
        // Client::drop calls its private runtime. That panics on the process runtime.
        let _ = std::thread::Builder::new()
            .name("yakuma-pg-drop".into())
            .spawn(move || drop(client))
            .map(|t| t.join());
    }
}
impl Engine {
    fn execute(&mut self, sql: &str, params: &[String]) -> Result<()> {
        match &mut self.backend {
            Backend::Duck(c) => {
                let refs: Vec<&dyn duckdb::ToSql> =
                    params.iter().map(|s| s as &dyn duckdb::ToSql).collect();
                c.execute(sql, refs.as_slice())?;
            }
            Backend::Pg(Some(c)) => {
                let refs: Vec<&(dyn postgres::types::ToSql + Sync)> = params
                    .iter()
                    .map(|s| s as &(dyn postgres::types::ToSql + Sync))
                    .collect();
                c.execute(&pg_sql(sql), &refs)?;
            }
            Backend::Pg(None) => return Err(anyhow::anyhow!("PostgreSQL client is closed")),
        }
        Ok(())
    }
    fn batch(&mut self, sql: &str) -> Result<()> {
        match &mut self.backend {
            Backend::Duck(c) => c.execute_batch(sql)?,
            Backend::Pg(Some(c)) => c.batch_execute(sql)?,
            Backend::Pg(None) => return Err(anyhow::anyhow!("PostgreSQL client is closed")),
        }
        Ok(())
    }
    fn query(&mut self, sql: &str, params: &[String]) -> Result<Vec<String>> {
        match &mut self.backend {
            Backend::Duck(c) => {
                let mut s = c.prepare(sql)?;
                let refs: Vec<&dyn duckdb::ToSql> =
                    params.iter().map(|s| s as &dyn duckdb::ToSql).collect();
                let rows = s.query_map(refs.as_slice(), |r| r.get(0))?;
                Ok(rows.collect::<std::result::Result<_, _>>()?)
            }
            Backend::Pg(Some(c)) => {
                let refs: Vec<&(dyn postgres::types::ToSql + Sync)> = params
                    .iter()
                    .map(|s| s as &(dyn postgres::types::ToSql + Sync))
                    .collect();
                Ok(c.query(&pg_sql(sql), &refs)?
                    .iter()
                    .map(|r| r.get(0))
                    .collect())
            }
            Backend::Pg(None) => Err(anyhow::anyhow!("PostgreSQL client is closed")),
        }
    }
    fn get<T: DeserializeOwned>(&mut self, ns: &str, id: &str) -> Result<Option<T>> {
        self.query(
            "SELECT document FROM yakuma_records WHERE namespace=? AND id=?",
            &[ns.into(), id.into()],
        )?
        .first()
        .map(|s| serde_json::from_str(s).map_err(Into::into))
        .transpose()
    }
    fn list<T: DeserializeOwned>(&mut self, ns: &str, scope: Option<&str>) -> Result<Vec<T>> {
        let mut sql = "SELECT document FROM yakuma_records WHERE namespace=?".to_owned();
        let mut args = vec![ns.into()];
        if let Some(scope) = scope {
            sql.push_str(" AND scope=?");
            args.push(scope.into());
        }
        sql.push_str(" ORDER BY stamp,id");
        self.query(&sql, &args)?
            .into_iter()
            .map(|s| serde_json::from_str(&s).map_err(Into::into))
            .collect()
    }
    fn put<T: Serialize>(
        &mut self,
        ns: &str,
        id: &str,
        scope: &str,
        epoch: i64,
        stamp: i64,
        value: &T,
    ) -> Result<()> {
        self.execute("INSERT INTO yakuma_records VALUES (?,?,?,CAST(? AS BIGINT),CAST(? AS BIGINT),?) ON CONFLICT(namespace,id) DO UPDATE SET scope=excluded.scope,epoch=excluded.epoch,stamp=excluded.stamp,document=excluded.document",&[ns.into(),id.into(),scope.into(),epoch.to_string(),stamp.to_string(),serde_json::to_string(value)?])
    }
    fn tx<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.batch("BEGIN")?;
        // PostgreSQL serialization is explicit: supports one Yakuma process with concurrent lanes.
        if matches!(self.backend, Backend::Pg(_)) {
            self.batch("LOCK TABLE yakuma_records IN EXCLUSIVE MODE")?;
        }
        match f(self) {
            Ok(v) => {
                self.batch("COMMIT")?;
                Ok(v)
            }
            Err(e) => {
                let _ = self.batch("ROLLBACK");
                Err(e)
            }
        }
    }
    fn observe(&mut self, observed: &Scope, boundary: i64) -> Result<Scope> {
        let mut s = self
            .get::<Scope>("channel", &observed.channel_id)?
            .unwrap_or_else(|| observed.clone());
        ensure!(s.guild_id == observed.guild_id, "channel guild mismatch");
        if observed.observed_at >= s.observed_at {
            if observed.adult != s.adult {
                s.epoch += 1;
                s.history_after = Some(boundary);
            }
            s.adult = observed.adult;
            s.observed_at = observed.observed_at;
        }
        self.put(
            "channel",
            &s.channel_id,
            &s.key(),
            s.epoch,
            s.observed_at,
            &s,
        )?;
        Ok(s)
    }
    fn audit(&mut self, id: &str, command: bool, event: &Audit) -> Result<()> {
        self.put(
            "audit",
            &uuid::Uuid::new_v4().to_string(),
            id,
            0,
            now(),
            &json!({"id":id,"command":command,"event":event,"at":now()}),
        )
    }
    fn save_message(&mut self, scope: &Scope, m: &Message) -> Result<()> {
        if self.get::<Message>("message", &m.id)?.is_none() {
            self.put("message", &m.id, &scope.key(), scope.epoch, m.created_at, m)?;
        }
        Ok(())
    }
    fn save_turn(&mut self, t: &Turn) -> Result<()> {
        self.put(
            "turn",
            &t.id,
            &t.scope.key(),
            t.scope.epoch,
            t.message.created_at,
            t,
        )
    }
    fn apply(&mut self, id: &str, entry: &Entry) -> Result<()> {
        if self.get::<Value>("receipt", id)?.is_some() {
            return Ok(());
        }
        match entry {
            Entry::Channel { scope } => {
                self.observe(scope, scope.observed_at)?;
            }
            Entry::Incoming {
                turn,
                eligible,
                installed,
                peer_final,
                reference_failed,
            } => {
                let existing = self.get::<Turn>("turn", &turn.id)?;
                if existing
                    .as_ref()
                    .is_none_or(|t| t.peer_pending && *peer_final && turn.message.is_bot)
                {
                    let scope = self.observe(&turn.scope, turn.scope.observed_at)?;
                    let stale = scope.adult != turn.scope.adult
                        || scope
                            .history_after
                            .is_some_and(|x| turn.message.created_at < x)
                        || existing
                            .as_ref()
                            .is_some_and(|prior| prior.scope.epoch != scope.epoch);
                    let mut t = turn.clone();
                    t.scope = scope.clone();
                    if stale {
                        t.scope.epoch = -1;
                    }
                    t.state = if *eligible && !stale && !turn.peer_pending {
                        "queued"
                    } else {
                        "skipped"
                    }
                    .into();
                    if existing.is_some() {
                        self.put(
                            "message",
                            &t.id,
                            &t.scope.key(),
                            t.scope.epoch,
                            t.message.created_at,
                            &t.message,
                        )?;
                    } else {
                        self.save_message(&t.scope, &t.message)?;
                    }
                    self.save_turn(&t)?;
                    self.audit(&t.id,false,&Audit::new("trigger",&t.state,json!({"trigger":t.trigger,"stale":stale,"installedAtReceipt":installed,"referenceLookupFailed":reference_failed,"peerPending":t.peer_pending,"peerFinal":peer_final})))?;
                }
            }
            Entry::Audit { id, command, event } => self.audit(id, *command, event)?,
            Entry::Thinking {
                id,
                outcome,
                message_id,
            } => {
                if let Some(mut t) = self.get::<Turn>("turn", id)? {
                    match outcome.as_str() {
                        "started" => t.thinking_started_at = Some(now()),
                        "posted" => t.thinking_id = message_id.clone(),
                        "rejected" => t.thinking_started_at = None,
                        _ => {}
                    }
                    self.save_turn(&t)?;
                    self.audit(
                        id,
                        false,
                        &Audit::new("thinking", outcome, json!({"messageId":message_id})),
                    )?;
                }
            }
            Entry::Finish {
                id,
                outcome,
                reply,
                reason,
            } => {
                if let Some(mut t) = self.get::<Turn>("turn", id)? {
                    if t.state == "processing" {
                        t.state = if reply.is_some() || t.thinking_started_at.is_some() {
                            "ready"
                        } else {
                            outcome
                        }
                        .into();
                        t.reply = reply.clone();
                        self.save_turn(&t)?;
                    }
                    self.audit(
                        id,
                        false,
                        &Audit::new(
                            "turn",
                            outcome,
                            json!({"reply":reply,"detail":{"reason":reason}}),
                        ),
                    )?;
                }
            }
            Entry::Delivery {
                id,
                outcome,
                message,
                reason,
            } => {
                if let Some(mut t) = self.get::<Turn>("turn", id)? {
                    if let Some(m) = message {
                        self.save_message(&t.scope, m)?;
                    }
                    t.state = outcome.clone();
                    self.save_turn(&t)?;
                    self.audit(id,false,&Audit::new("delivery",outcome,json!({"responseId":message.as_ref().map(|m|&m.id),"detail":{"reason":reason}})))?;
                }
            }
            Entry::CommandReceived { invocation } | Entry::DmQueued { invocation } => {
                let queued = matches!(entry, Entry::DmQueued { .. });
                let previous = self.get::<Value>("command", &invocation.id)?;
                if previous.is_none()
                    || !queued && previous.is_some_and(|v| v["outcome"] == "queued")
                {
                    let outcome = if queued { "queued" } else { "received" };
                    self.put(
                        "command",
                        &invocation.id,
                        invocation.channel_id.as_deref().unwrap_or(""),
                        0,
                        invocation.occurred_at,
                        &json!({"invocation":invocation,"outcome":outcome}),
                    )?;
                }
            }
            Entry::CommandResult { id, result } => {
                if let Some(mut v) = self.get::<Value>("command", id)?
                    && v["outcome"] == "received"
                {
                    v["outcome"] = json!(result.outcome);
                    v["result"] = json!(result);
                    v["completedAt"] = json!(now());
                    v["replyStatus"] =
                        if result.reply.is_some() || result.code.starts_with("catchup_") {
                            json!("pending")
                        } else {
                            Value::Null
                        };
                    self.put("command", id, "", 0, now(), &v)?;
                }
            }
            Entry::CommandReply { id, status } => {
                if let Some(mut v) = self.get::<Value>("command", id)?
                    && v["replyStatus"] == "pending"
                {
                    v["replyStatus"] = json!(status);
                    self.put("command", id, "", 0, now(), &v)?;
                }
            }
        }
        self.put("receipt", id, "", 0, now(), &json!(true))?;
        Ok(())
    }
}
fn pg_sql(sql: &str) -> String {
    // The shared statements bind numbers as text. A direct CAST makes Postgres
    // infer int8/int4 and the typed driver then rejects the string.
    let sql = sql
        .replace("CAST(? AS BIGINT)", "CAST(CAST(? AS TEXT) AS BIGINT)")
        .replace("CAST(? AS INTEGER)", "CAST(CAST(? AS TEXT) AS INTEGER)");
    let mut i = 0;
    sql.chars()
        .map(|c| {
            if c == '?' {
                i += 1;
                format!("${i}")
            } else {
                c.to_string()
            }
        })
        .collect()
}

#[derive(Clone)]
pub struct Store(Arc<Mutex<Engine>>);
#[derive(Clone, Serialize, Deserialize)]
pub struct Vector {
    pub id: String,
    pub key: String,
    pub vector: Vec<f64>,
    pub text: Option<String>,
    pub scope: Option<String>,
    pub epoch: Option<i64>,
    pub stamp: i64,
}
#[derive(Clone, Debug)]
pub struct Match {
    pub id: String,
    pub text: String,
    pub message: Option<Message>,
    pub similarity: f64,
}
fn off_runtime<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> impl std::future::Future<Output = Result<T>> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("yakuma-store".into())
        .spawn(move || {
            let _ = tx.send(f());
        })
        .expect("store thread");
    async move {
        rx.await
            .map_err(|_| anyhow::anyhow!("store thread failed"))?
    }
}

impl Store {
    pub async fn open(config: Database) -> Result<Self> {
        // postgres::Client owns a Tokio runtime. Calling it from this process
        // runtime, including spawn_blocking, panics. Use a plain thread.
        off_runtime(move || {
            let backend=match &config {
                Database::Duckdb(path) => Backend::Duck(open_duckdb(path)?),
                Database::Postgres(url)=>Backend::Pg(Some(Box::new(postgres::Client::connect(url,tokio_postgres_rustls::MakeRustlsConnect::with_webpki_roots()).map_err(|_|anyhow::anyhow!("Yakuma PostgreSQL connection failed"))?))),
            };
            let mut e=Engine{backend};
            if matches!(e.backend,Backend::Duck(_)){e.batch("SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; SET threads=2")?;}
            let tables=e.query("SELECT table_name FROM information_schema.tables WHERE table_schema='main' OR table_schema='public'",&[])?;
            if !tables.iter().any(|n|n=="yakuma_meta") {
                ensure!(tables.is_empty(),"refusing to initialize a nonempty database without Yakuma identity");
                e.batch(include_str!("../migrations/001-state.sql"))?;
            }
            ensure!(e.query("SELECT identity FROM yakuma_meta WHERE version=1",&[])?.as_slice()==["DiscordYakuma"],"unknown Yakuma migration version/identity");
            #[cfg(unix)]
            if let Database::Duckdb(path) = config {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
            }
            Ok(Self(Arc::new(Mutex::new(e))))
        }).await
    }
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Engine) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let e = self.0.clone();
        off_runtime(move || {
            let mut engine = e.lock().map_err(|_| anyhow::anyhow!("store poisoned"))?;
            f(&mut engine)
        })
        .await
    }
    pub async fn apply(&self, id: String, entry: Entry) -> Result<()> {
        self.run(move |e| e.tx(|e| e.apply(&id, &entry))).await
    }
    pub async fn observe(&self, s: Scope) -> Result<Scope> {
        self.run(move |e| e.tx(|e| e.observe(&s, s.observed_at)))
            .await
    }
    pub async fn scope(&self, id: &str) -> Result<Option<Scope>> {
        let id = id.to_owned();
        self.run(move |e| e.get("channel", &id)).await
    }
    pub async fn matches(&self, t: &Turn) -> Result<bool> {
        Ok(self.scope(&t.scope.channel_id).await?.is_some_and(|s| {
            s.guild_id == t.scope.guild_id
                && s.epoch == t.scope.epoch
                && s.adult == t.scope.adult
                && (!t.automatic() || s.installed_at.is_some_and(|a| a <= t.message.created_at))
        }))
    }
    pub async fn installation(
        &self,
        s: Scope,
        action: String,
        id: String,
        actor: String,
        at: i64,
    ) -> Result<(bool, bool)> {
        self.run(move|e|e.tx(|e|{
            let mut s=e.observe(&s,s.observed_at)?;
            if e.get::<Value>("installation",&id)?.is_some(){return Ok((false,s.installed_at.is_some()));}
            let enabled=action=="install";let changed=enabled!=s.installed_at.is_some();
            if changed {s.installed_at=enabled.then_some(at);e.put("channel",&s.channel_id,&s.key(),s.epoch,s.observed_at,&s)?;}
            e.put("installation",&id,&s.key(),s.epoch,at,&json!({"id":id,"actor":actor,"action":action,"changed":changed,"enabled":enabled,"at":at}))?;
            Ok((changed,enabled))
        })).await
    }
    pub async fn turn(&self, id: &str) -> Result<Option<Turn>> {
        let id = id.to_owned();
        self.run(move |e| e.get("turn", &id)).await
    }
    pub async fn claim(&self, id: &str) -> Result<Option<Turn>> {
        let id = id.to_owned();
        self.run(move |e| {
            e.tx(|e| {
                let Some(mut t) = e.get::<Turn>("turn", &id)? else {
                    return Ok(None);
                };
                if t.state == "queued" {
                    t.state = "processing".into();
                    e.save_turn(&t)?;
                    e.audit(&id, false, &Audit::new("turn", "started", Value::Null))?;
                }
                Ok(Some(t))
            })
        })
        .await
    }
    pub async fn pending(&self) -> Result<Vec<Turn>> {
        self.run(|e| {
            Ok(e.list::<Turn>("turn", None)?
                .into_iter()
                .filter(|t| ["queued", "ready", "sending"].contains(&t.state.as_str()))
                .collect())
        })
        .await
    }
    pub async fn pending_dms(&self) -> Result<Vec<CommandInvocation>> {
        self.run(|e| {
            e.list::<Value>("command", None)?
                .into_iter()
                .filter(|v| v["outcome"] == "queued")
                .map(|mut v| serde_json::from_value(v["invocation"].take()).map_err(Into::into))
                .collect()
        })
        .await
    }
    pub async fn pending_dm(&self, id: String) -> Result<Option<CommandInvocation>> {
        self.run(move |e| {
            e.get::<Value>("command", &id)?
                .filter(|v| v["outcome"] == "queued")
                .map(|mut v| serde_json::from_value(v["invocation"].take()).map_err(Into::into))
                .transpose()
        })
        .await
    }
    pub async fn recover(&self) -> Result<()> {
        self.run(|e| {
            e.tx(|e| {
                for mut t in e.list::<Turn>("turn", None)? {
                    if t.state == "processing" {
                        if t.automatic() && t.thinking_started_at.is_none() {
                            t.state = "interrupted".into();
                            t.reply = None;
                        } else {
                            t.state = "ready".into();
                            t.reply = Some(TEMPORARY_ERROR.into());
                        }
                        e.save_turn(&t)?;
                        e.audit(
                            &t.id,
                            false,
                            &Audit::new(
                                "turn",
                                "interrupted",
                                json!({"reason":"process_restarted"}),
                            ),
                        )?;
                    }
                }
                for mut v in e.list::<Value>("command", None)? {
                    let id = v["invocation"]["id"]
                        .as_str()
                        .context("command id")?
                        .to_owned();
                    if v["outcome"] == "received" {
                        if let Some(i) = e.get::<Value>("installation", &id)? {
                            v["outcome"] = json!(if i["changed"] == true {
                                "succeeded"
                            } else {
                                "no_change"
                            });
                            v["result"] = i;
                        } else if !e
                            .list::<Vector>("manual", None)?
                            .iter()
                            .filter(|x| x.id.starts_with(&format!("knowledge:{id}:")))
                            .collect::<Vec<_>>()
                            .is_empty()
                        {
                            v["outcome"] = json!("succeeded");
                            v["result"] = json!({"code":"memory_stored_recovered"});
                        } else {
                            v["outcome"] = json!("interrupted");
                            v["result"] = json!({"code":"process_restarted"});
                        }
                    }
                    if v["replyStatus"] == "pending" {
                        v["replyStatus"] = json!("unknown");
                    }
                    e.put("command", &id, "", 0, now(), &v)?;
                }
                Ok(())
            })
        })
        .await
    }
    pub async fn recent(&self, t: &Turn, limit: usize) -> Result<Vec<Message>> {
        let t = t.clone();
        self.run(move|e|{
            // Filter in SQL before deserializing; no retained in-memory history cache.
            let data=e.query("SELECT document FROM yakuma_records WHERE namespace='message' AND scope=? AND epoch=CAST(? AS BIGINT) AND stamp>=CAST(? AS BIGINT) AND (length(id)<CAST(? AS INTEGER) OR (length(id)=CAST(? AS INTEGER) AND id<?)) ORDER BY length(id) DESC,id DESC LIMIT CAST(? AS INTEGER)",&[t.scope.key(),t.scope.epoch.to_string(),t.scope.history_after.unwrap_or(i64::MIN).to_string(),t.id.len().to_string(),t.id.len().to_string(),t.id,limit.to_string()])?;
            data.iter().map(|s|serde_json::from_str(s).map_err(Into::into)).collect()
        }).await
    }
    pub async fn save_context(&self, s: Scope, messages: Vec<Message>) -> Result<()> {
        self.run(move |e| {
            e.tx(|e| {
                for m in messages {
                    e.save_message(&s, &m)?;
                }
                Ok(())
            })
        })
        .await
    }
    pub async fn save_ocr(&self, id: String, ocr: String) -> Result<()> {
        self.run(move |e| {
            e.tx(|e| {
                if let Some(mut m) = e.get::<Message>("message", &id)? {
                    m.ocr = Some(ocr);
                    let row = e.query(
                        "SELECT scope FROM yakuma_records WHERE namespace='message' AND id=?",
                        std::slice::from_ref(&id),
                    )?;
                    e.execute(
                        "UPDATE yakuma_records SET document=? WHERE namespace='message' AND id=?",
                        &[serde_json::to_string(&m)?, id],
                    )?;
                    drop(row);
                }
                Ok(())
            })
        })
        .await
    }
    pub async fn start_sending(&self, id: &str) -> Result<Turn> {
        let id = id.to_owned();
        self.run(move |e| {
            e.tx(|e| {
                let mut t: Turn = e.get("turn", &id)?.context("missing turn")?;
                t.state = "sending".into();
                t.send_attempts += 1;
                t.send_started_at.get_or_insert(now());
                e.save_turn(&t)?;
                Ok(t)
            })
        })
        .await
    }
    pub async fn save_vectors(
        &self,
        s: Scope,
        key: String,
        values: Vec<(String, Vec<f64>)>,
    ) -> Result<()> {
        self.run(move |e| {
            e.tx(|e| {
                for (id, vector) in values {
                    valid_vector(&vector)?;
                    let v = Vector {
                        id: id.clone(),
                        key: key.clone(),
                        vector,
                        text: None,
                        scope: Some(s.key()),
                        epoch: Some(s.epoch),
                        stamp: now(),
                    };
                    e.put(
                        "vector",
                        &format!("{key}:{id}"),
                        &s.key(),
                        s.epoch,
                        now(),
                        &v,
                    )?;
                }
                Ok(())
            })
        })
        .await
    }
    pub async fn missing_vectors(&self, key: String, ids: Vec<String>) -> Result<Vec<String>> {
        self.run(move |e| {
            let mut missing = vec![];
            for id in ids {
                if e.get::<Vector>("vector", &format!("{key}:{id}"))?.is_none() {
                    missing.push(id);
                }
            }
            Ok(missing)
        })
        .await
    }
    pub async fn remember(
        &self,
        s: Option<Scope>,
        inv: CommandInvocation,
        key: String,
        chunks: Vec<(String, Vec<f64>)>,
    ) -> Result<Option<usize>> {
        self.run(move |e| {
            e.tx(|e| {
                let Some(c) = e.get::<Value>("command", &inv.id)? else {
                    return Ok(None);
                };
                let received: CommandInvocation = serde_json::from_value(c["invocation"].clone())?;
                if received.actor_id != inv.actor_id
                    || received.command_name != "remember"
                    || received.guild_id != s.as_ref().map(|s| s.guild_id.clone())
                    || s.as_ref()
                        .is_some_and(|s| Some(&s.channel_id) != received.channel_id.as_ref())
                {
                    return Ok(None);
                }
                let prefix = format!("knowledge:{}:", inv.id);
                let count = e
                    .list::<Vector>("manual", None)?
                    .iter()
                    .filter(|v| v.id.starts_with(&prefix))
                    .count();
                if count > 0 {
                    return Ok(Some(count));
                }
                if let Some(s) = &s {
                    let current = e.get::<Scope>("channel", &s.channel_id)?;
                    if !current.is_some_and(|c| {
                        c.guild_id == s.guild_id && c.epoch == s.epoch && c.adult == s.adult
                    }) {
                        return Ok(None);
                    }
                }
                for (i, (text, vector)) in chunks.iter().enumerate() {
                    valid_vector(vector)?;
                    ensure!(
                        !text.is_empty() && text.chars().count() <= 700,
                        "invalid chunk"
                    );
                    let id = format!("{prefix}{i}");
                    let v = Vector {
                        id: id.clone(),
                        key: key.clone(),
                        vector: vector.clone(),
                        text: Some(text.clone()),
                        scope: s.as_ref().map(Scope::key),
                        epoch: s.as_ref().map(|s| s.epoch),
                        stamp: now(),
                    };
                    e.put(
                        "manual",
                        &id,
                        v.scope.as_deref().unwrap_or("global"),
                        v.epoch.unwrap_or(0),
                        now(),
                        &v,
                    )?;
                }
                Ok(Some(chunks.len()))
            })
        })
        .await
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn search(
        &self,
        t: &Turn,
        key: String,
        query: Vec<f64>,
        older_than: String,
        excluded: Vec<String>,
        min: f64,
        limit: usize,
    ) -> Result<Vec<Match>> {
        let t = t.clone();
        self.run(move |e| {
            valid_vector(&query)?;
            let mut matches = vec![];
            let mut candidates = e.list::<Vector>("vector", Some(&t.scope.key()))?;
            candidates.extend(e.list::<Vector>("manual", None)?);
            for v in candidates {
                if v.key != key
                    || v.vector.len() != query.len()
                    || v.scope
                        .as_ref()
                        .is_some_and(|s| s != &t.scope.key() || v.epoch != Some(t.scope.epoch))
                {
                    continue;
                }
                let similarity = cosine(&query, &v.vector);
                if !similarity.is_finite() || similarity < min {
                    continue;
                }
                if let Some(text) = v.text {
                    matches.push(Match {
                        id: v.id,
                        text,
                        message: None,
                        similarity,
                    });
                } else if !excluded.contains(&v.id)
                    && snowflake_lt(&v.id, &older_than)
                    && let Some(m) = e.get::<Message>("message", &v.id)?
                    && t.scope.history_after.is_none_or(|at| m.created_at >= at)
                {
                    matches.push(Match {
                        id: v.id,
                        text: m.text.clone(),
                        message: Some(m),
                        similarity,
                    });
                }
            }
            matches.sort_by(|a, b| {
                b.similarity
                    .total_cmp(&a.similarity)
                    .then_with(|| a.message.is_some().cmp(&b.message.is_some()))
                    .then_with(|| b.id.cmp(&a.id))
            });
            matches.truncate(limit);
            Ok(matches)
        })
        .await
    }
    pub async fn peer_claim(&self, t: &Turn, p: Peers) -> Result<(bool, String)> {
        let t = t.clone();
        self.run(move |e| {
            e.tx(|e| {
                let deny = |s: &str| Ok((false, s.into()));
                if !t.message.is_bot
                    || !p.ids.contains(&t.message.author_id)
                    || p.max_turns_per_human == 0
                {
                    return deny("peer_disabled");
                }
                let s: Scope = e
                    .get("channel", &t.scope.channel_id)?
                    .context("channel missing")?;
                if s.epoch != t.scope.epoch
                    || !s.installed_at.is_some_and(|a| a <= t.message.created_at)
                {
                    return deny("peer_not_installed");
                }
                let mut humans = e
                    .list::<Message>("message", Some(&s.key()))?
                    .into_iter()
                    .filter(|m| {
                        !m.is_bot
                            && m.role == "user"
                            && snowflake_lt(&m.id, &t.id)
                            && m.created_at >= s.installed_at.unwrap_or(i64::MAX)
                            && m.created_at >= now() - (p.human_window_seconds * 1000) as i64
                            && m.created_at <= now()
                    })
                    .collect::<Vec<_>>();
                humans.sort_by(|a, b| b.id.cmp(&a.id));
                let Some(human) = humans.first() else {
                    return deny("peer_no_recent_human");
                };
                let claims = e.list::<Value>("peer", Some(&s.key()))?;
                if claims
                    .iter()
                    .filter(|c| c["human"] == human.id && c["epoch"] == s.epoch)
                    .count()
                    >= p.max_turns_per_human
                {
                    return deny("peer_turn_limit");
                }
                if claims.iter().any(|c| {
                    c["at"].as_i64().unwrap_or(0) > now() - (p.cooldown_seconds * 1000) as i64
                }) {
                    return deny("peer_cooldown");
                }
                if e.get::<Value>("peer", &t.id)?.is_some() {
                    return deny("peer_duplicate");
                }
                e.put(
                    "peer",
                    &t.id,
                    &s.key(),
                    s.epoch,
                    now(),
                    &json!({"human":human.id,"at":now(),"epoch":s.epoch}),
                )?;
                Ok((true, "peer_reserved".into()))
            })
        })
        .await
    }
    pub async fn records(&self, namespace: &str) -> Result<Vec<Value>> {
        let ns = namespace.to_owned();
        self.run(move |e| e.list(&ns, None)).await
    }
}
pub fn snowflake_lt(a: &str, b: &str) -> bool {
    a.len() < b.len() || a.len() == b.len() && a < b
}
pub fn valid_vector(v: &[f64]) -> Result<()> {
    ensure!(
        !v.is_empty()
            && v.len() <= 16000
            && v.iter().all(|n| n.is_finite())
            && v.iter().any(|n| *n != 0.0),
        "invalid embedding"
    );
    Ok(())
}
pub fn cosine(a: &[f64], b: &[f64]) -> f64 {
    let dot: f64 = a.iter().zip(b).map(|(a, b)| a * b).sum();
    let norm = |v: &[f64]| v.iter().map(|n| n * n).sum::<f64>().sqrt();
    dot / (norm(a) * norm(b))
}
pub fn private_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn open_duckdb(path: &Path) -> Result<duckdb::Connection> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        let mut dirs = std::fs::DirBuilder::new();
        dirs.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dirs.mode(0o700);
        }
        dirs.create(parent)?;
    }
    Ok(duckdb::Connection::open(path)?)
}
