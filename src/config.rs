use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};
use url::Url;

#[derive(Clone, Debug, Deserialize, Serialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Tuning {
    pub effort: Option<String>,
    pub control_effort: Option<String>,
    pub review_effort: Option<String>,
    pub max_output_tokens: Option<u32>,
    pub control_max_tokens: Option<u32>,
    pub review_max_tokens: Option<u32>,
    pub request_timeout_ms: Option<u64>,
    pub max_attempts: Option<usize>,
    pub token_parameter: Option<String>,
    pub json_mode: Option<bool>,
}
impl Tuning {
    pub fn overlay(&self, other: &Self) -> Result<Self> {
        let mut a = serde_json::to_value(self)?;
        for (k, v) in serde_json::to_value(other)?.as_object().context("tuning")? {
            if !v.is_null() {
                a[k] = v.clone();
            }
        }
        Ok(serde_json::from_value(a)?)
    }
    fn validate(&self) -> Result<()> {
        for (v, min, max) in [
            (self.max_output_tokens, 128, 16384),
            (self.control_max_tokens, 128, 8192),
            (self.review_max_tokens, 128, 8192),
        ] {
            ensure!(
                v.is_none_or(|v| (min..=max).contains(&v)),
                "invalid token limit"
            );
        }
        ensure!(
            self.request_timeout_ms
                .is_none_or(|v| (5000..=300000).contains(&v)),
            "invalid timeout"
        );
        ensure!(
            self.max_attempts.is_none_or(|v| (1..=2).contains(&v)),
            "invalid maxAttempts"
        );
        for e in [&self.effort, &self.control_effort, &self.review_effort]
            .into_iter()
            .flatten()
        {
            ensure!(
                ["provider", "low", "medium", "high", "xhigh", "none"].contains(&e.as_str()),
                "invalid reasoning effort"
            );
        }
        ensure!(
            self.token_parameter
                .as_ref()
                .is_none_or(|s| ["max_tokens", "max_completion_tokens"].contains(&s.as_str())),
            "invalid tokenParameter"
        );
        Ok(())
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RouteFile {
    pub id: String,
    pub provider: Option<String>,
    pub base_url: Option<String>,
    pub api_key_env: Option<String>,
    pub model: String,
    #[serde(flatten)]
    pub tuning: Tuning,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConversationLimits {
    pub history_messages: usize,
    pub memory_results: usize,
    pub ocr_attachments: usize,
}
impl Default for ConversationLimits {
    fn default() -> Self {
        Self {
            history_messages: 20,
            memory_results: 5,
            ocr_attachments: 2,
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct Failover {
    pub quota_cooldown_seconds: u64,
    pub failure_cooldown_seconds: u64,
}
impl Default for Failover {
    fn default() -> Self {
        Self {
            quota_cooldown_seconds: 300,
            failure_cooldown_seconds: 30,
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct CatchupLimits {
    pub enabled: bool,
    pub max_hours: usize,
    pub min_messages: usize,
    pub max_messages: usize,
    pub page_cap: usize,
    pub single_pass_chars: usize,
    pub max_chunks: usize,
    pub max_reply_chars: usize,
    pub include_peer_bots: bool,
    pub persist_fetched: bool,
    pub cooldown_seconds: usize,
    pub max_concurrent: usize,
    pub max_runs_per_channel_per_hour: usize,
    pub timezone: String,
}
impl Default for CatchupLimits {
    fn default() -> Self {
        Self {
            enabled: true,
            max_hours: 12,
            min_messages: 5,
            max_messages: 600,
            page_cap: 10,
            single_pass_chars: 20000,
            max_chunks: 4,
            max_reply_chars: 1900,
            include_peer_bots: true,
            persist_fetched: true,
            cooldown_seconds: 120,
            max_concurrent: 2,
            max_runs_per_channel_per_hour: 12,
            timezone: "Asia/Hong_Kong".into(),
        }
    }
}
impl CatchupLimits {
    pub fn validate(&self) -> Result<()> {
        for (value, min, max) in [
            (self.max_hours, 1, 24),
            (self.min_messages, 1, 50),
            (self.max_messages, 50, 2000),
            (self.page_cap, 1, 30),
            (self.single_pass_chars, 4000, 60000),
            (self.max_chunks, 1, 8),
            (self.max_reply_chars, 500, 1990),
            (self.cooldown_seconds, 0, 3600),
            (self.max_concurrent, 1, 8),
            (self.max_runs_per_channel_per_hour, 1, 120),
        ] {
            ensure!((min..=max).contains(&value), "invalid catchup limits");
        }
        crate::catchup::Timezone::load(&self.timezone)?;
        Ok(())
    }
}
#[derive(Clone, Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
pub struct FileConfig {
    pub remember_allowed_user_ids: HashSet<String>,
    pub llm_providers: Vec<RouteFile>,
    pub model_defaults: Tuning,
    pub failover: Failover,
    pub conversation: ConversationLimits,
    pub catchup: CatchupLimits,
}
#[derive(Clone)]
pub struct Route {
    pub id: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub model: String,
    pub tuning: Tuning,
}
#[derive(Clone)]
pub enum Database {
    Duckdb(PathBuf),
    Postgres(String),
}
#[derive(Clone, Debug)]
pub struct Peers {
    pub ids: HashSet<String>,
    pub max_turns_per_human: usize,
    pub cooldown_seconds: u64,
    pub human_window_seconds: u64,
}
#[derive(Clone)]
pub struct Config {
    pub token: String,
    pub application_id: Option<u64>,
    pub test_guild_id: Option<u64>,
    pub database: Database,
    pub routes: Vec<Route>,
    pub failover: Failover,
    pub limits: ConversationLimits,
    pub catchup: CatchupLimits,
    pub allowed_memory_users: HashSet<String>,
    pub peers: Peers,
    pub embedding: Option<Route>,
    pub min_similarity: f64,
    pub searxng_url: Option<String>,
    pub privacy_url: Option<String>,
    pub ocr: bool,
    pub spool_dir: PathBuf,
}
pub fn valid_id(id: &str) -> bool {
    (17..=20).contains(&id.len())
        && id.bytes().all(|b| b.is_ascii_digit())
        && id.parse::<u64>().is_ok()
}
pub fn api_url(value: &str) -> Result<Url> {
    let u = Url::parse(value).context("invalid API URL")?;
    ensure!(
        ["https", "http"].contains(&u.scheme())
            && u.username().is_empty()
            && u.password().is_none()
            && u.query().is_none()
            && u.fragment().is_none(),
        "API URL must not contain credentials, query or fragment"
    );
    Ok(u)
}
fn read(env: &HashMap<String, String>, key: &str) -> Option<String> {
    env.get(key)
        .map(|x| x.trim())
        .filter(|x| !x.is_empty())
        .map(str::to_owned)
}
fn int(env: &HashMap<String, String>, key: &str, default: u64, min: u64, max: u64) -> Result<u64> {
    let n = read(env, key)
        .map(|x| x.parse::<u64>())
        .transpose()
        .with_context(|| format!("Set a valid {key}"))?
        .unwrap_or(default);
    ensure!((min..=max).contains(&n), "Set a valid {key}");
    Ok(n)
}
impl FileConfig {
    pub fn load(path: &Path, explicit: bool) -> Result<Self> {
        if !path.exists() {
            ensure!(
                !explicit,
                "BOT_CONFIG_PATH does not point to a readable configuration file"
            );
            return Ok(Self::default());
        }
        let config: Self =
            serde_json::from_slice(&std::fs::read(path).context("configuration unreadable")?)
                .map_err(|_| anyhow::anyhow!("invalid configuration JSON or unsupported field"))?;
        config.catchup.validate()?;
        Ok(config)
    }
}
impl Config {
    pub fn load() -> Result<Self> {
        let env = std::env::vars().collect();
        let path = read(&env, "BOT_CONFIG_PATH");
        let f = FileConfig::load(
            Path::new(path.as_deref().unwrap_or("config.json")),
            path.is_some(),
        )?;
        Self::from_env(&env, f)
    }
    pub fn from_env(env: &HashMap<String, String>, file: FileConfig) -> Result<Self> {
        ensure!(
            file.remember_allowed_user_ids.iter().all(|s| valid_id(s)),
            "invalid rememberAllowedUserIds"
        );
        file.model_defaults.validate()?;
        file.catchup.validate()?;
        let limits = file.conversation;
        ensure!(
            (1..=50).contains(&limits.history_messages)
                && (1..=15).contains(&limits.memory_results)
                && (1..=5).contains(&limits.ocr_attachments),
            "invalid conversation limits"
        );
        ensure!(
            (1..=86400).contains(&file.failover.quota_cooldown_seconds)
                && (1..=3600).contains(&file.failover.failure_cooldown_seconds),
            "invalid failover cooldown"
        );
        let token = read(env, "DISCORD_TOKEN").context("Set DISCORD_TOKEN")?;
        let id = |key: &str| -> Result<Option<u64>> {
            read(env, key)
                .map(|s| {
                    ensure!(valid_id(&s), "invalid Discord ID");
                    Ok(s.parse()?)
                })
                .transpose()
        };
        let spool_dir = PathBuf::from(read(env, "SPOOL_DIR").unwrap_or(".yakuma/inbox".into()));
        let driver = read(env, "DATABASE_DRIVER").unwrap_or(
            if read(env, "DATABASE_URL").is_some() {
                "postgres"
            } else {
                "duckdb"
            }
            .into(),
        );
        let database = match driver.as_str() {
            "duckdb" => {
                let p = read(env, "DUCKDB_PATH")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| {
                        spool_dir
                            .parent()
                            .unwrap_or(Path::new(".yakuma"))
                            .join("yakuma.duckdb")
                    });
                ensure!(
                    p.to_string_lossy() != ":memory:"
                        && !p.as_os_str().to_string_lossy().contains('\0'),
                    "persistent DuckDB path required"
                );
                Database::Duckdb(p)
            }
            "postgres" => {
                let s = read(env, "DATABASE_URL").context("Set DATABASE_URL")?;
                let u = Url::parse(&s).map_err(|_| anyhow::anyhow!("invalid DATABASE_URL"))?;
                ensure!(
                    ["postgres", "postgresql"].contains(&u.scheme())
                        && u.path().len() > 1
                        && u.fragment().is_none(),
                    "invalid DATABASE_URL"
                );
                Database::Postgres(s)
            }
            _ => bail!("invalid DATABASE_DRIVER"),
        };
        let mut defaults = Tuning::default();
        for (key, field) in [
            ("LLM_EFFORT", &mut defaults.effort),
            ("LLM_CONTROL_EFFORT", &mut defaults.control_effort),
            ("LLM_REVIEW_EFFORT", &mut defaults.review_effort),
        ] {
            *field = read(env, key);
        }
        defaults.max_output_tokens =
            Some(int(env, "LLM_MAX_OUTPUT_TOKENS", 4096, 128, 16384)? as u32);
        defaults.control_max_tokens =
            Some(int(env, "LLM_CONTROL_MAX_TOKENS", 1024, 128, 8192)? as u32);
        defaults.review_max_tokens =
            Some(int(env, "LLM_REVIEW_MAX_TOKENS", 2048, 128, 8192)? as u32);
        defaults.request_timeout_ms = Some(int(env, "LLM_TIMEOUT_MS", 90000, 5000, 300000)?);
        defaults.max_attempts = Some(int(env, "LLM_MAX_ATTEMPTS", 2, 1, 2)? as usize);
        let defaults = defaults.overlay(&file.model_defaults)?;
        ensure!(file.llm_providers.len() <= 5, "at most five routes");
        let route_files = if file.llm_providers.is_empty() {
            vec![RouteFile {
                id: "xai".into(),
                provider: read(env, "LLM_PROVIDER"),
                base_url: read(env, "LLM_BASE_URL"),
                api_key_env: None,
                model: read(env, "LLM_MODEL").unwrap_or("grok-4.7".into()),
                tuning: Tuning::default(),
            }]
        } else {
            file.llm_providers
        };
        let mut ids = HashSet::new();
        let mut routes = Vec::new();
        for r in route_files {
            ensure!(
                !r.id.is_empty()
                    && r.id.len() <= 32
                    && r.id
                        .bytes()
                        .enumerate()
                        .all(|(i, b)| b.is_ascii_alphanumeric() || (i > 0 && b"_-".contains(&b)))
                    && ids.insert(r.id.clone()),
                "invalid or duplicate route id"
            );
            ensure!(
                r.provider.as_ref().is_none_or(|v| v == "xai"),
                "runtime generation provider must be xai"
            );
            ensure!(!r.model.trim().is_empty(), "model must not be empty");
            let base = r.base_url.unwrap_or("https://api.x.ai/v1".into());
            ensure!(
                ["https://api.x.ai/v1", "https://us.api.x.ai/v1"]
                    .contains(&base.trim_end_matches('/')),
                "runtime generation endpoint must be official xAI"
            );
            let key = if let Some(k) = r.api_key_env {
                ensure!(
                    k.bytes().enumerate().all(|(i, b)| b.is_ascii_uppercase()
                        || i > 0 && (b.is_ascii_digit() || b == b'_')),
                    "invalid apiKeyEnv"
                );
                read(env, &k)
            } else {
                read(env, "LLM_API_KEY").or_else(|| read(env, "XAI_API_KEY"))
            };
            ensure!(key.is_some(), "Set XAI_API_KEY (or route apiKeyEnv)");
            let tuning = defaults.overlay(&r.tuning)?;
            tuning.validate()?;
            routes.push(Route {
                id: r.id,
                base_url: base,
                api_key: key,
                model: r.model,
                tuning,
            });
        }
        let embedding = if let Some(model) = read(env, "EMBEDDING_MODEL") {
            let provider = read(env, "EMBEDDING_PROVIDER");
            let preset = match provider.as_deref() {
                Some("openai") => Some(("https://api.openai.com/v1", "OPENAI_API_KEY")),
                Some("xai") => Some(("https://api.x.ai/v1", "XAI_API_KEY")),
                Some("ollama") => Some(("http://127.0.0.1:11434/v1", "")),
                Some(_) => bail!("use EMBEDDING_BASE_URL for other embedding providers"),
                None => None,
            };
            let base = read(env, "EMBEDDING_BASE_URL")
                .or_else(|| preset.map(|p| p.0.into()))
                .context("Set EMBEDDING_BASE_URL")?;
            api_url(&base)?;
            let key = read(env, "EMBEDDING_API_KEY").or_else(|| {
                preset
                    .filter(|p| p.0 == base.trim_end_matches('/'))
                    .and_then(|p| read(env, p.1))
            });
            Some(Route {
                id: "embedding".into(),
                base_url: base,
                api_key: key,
                model,
                tuning: Tuning::default(),
            })
        } else {
            ensure!(
                read(env, "EMBEDDING_BASE_URL").is_none()
                    && read(env, "EMBEDDING_PROVIDER").is_none(),
                "Set EMBEDDING_MODEL"
            );
            None
        };
        let peer_ids: HashSet<String> = read(env, "PEER_BOT_IDS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|x| !x.is_empty())
            .map(str::to_owned)
            .collect();
        ensure!(peer_ids.iter().all(|s| valid_id(s)), "invalid PEER_BOT_IDS");
        let min_similarity = read(env, "MEMORY_MIN_SIMILARITY")
            .unwrap_or("0.7".into())
            .parse::<f64>()
            .context("invalid MEMORY_MIN_SIMILARITY")?;
        ensure!(
            min_similarity.is_finite() && (0.0..=1.0).contains(&min_similarity),
            "invalid MEMORY_MIN_SIMILARITY"
        );
        let searxng_url = read(env, "SEARXNG_URL");
        let privacy_url = read(env, "PRIVACY_POLICY_URL");
        for u in [&searxng_url, &privacy_url].into_iter().flatten() {
            api_url(u)?;
        }
        let ocr = read(env, "OCR_ENABLED").unwrap_or("true".into());
        ensure!(
            ["true", "false"].contains(&ocr.as_str()),
            "invalid OCR_ENABLED"
        );
        Ok(Self {
            token,
            application_id: id("DISCORD_APPLICATION_ID")?,
            test_guild_id: id("DISCORD_TEST_GUILD_ID")?,
            database,
            routes,
            failover: file.failover,
            limits,
            catchup: file.catchup,
            allowed_memory_users: file.remember_allowed_user_ids,
            peers: Peers {
                ids: peer_ids,
                max_turns_per_human: int(env, "PEER_MAX_TURNS_PER_HUMAN", 1, 0, 3)? as usize,
                cooldown_seconds: int(env, "PEER_COOLDOWN_SECONDS", 60, 1, 3600)?,
                human_window_seconds: int(env, "PEER_HUMAN_WINDOW_SECONDS", 120, 1, 600)?,
            },
            embedding,
            min_similarity,
            searxng_url,
            privacy_url,
            ocr: ocr == "true",
            spool_dir,
        })
    }
}
