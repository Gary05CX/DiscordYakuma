use crate::{
    store::{Store, private_dir},
    types::{Audit, Entry},
};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use std::{
    fs::{File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::sync::Mutex;

pub const MAX_BYTES: u64 = 256 * 1024 * 1024;
pub const RESERVED_BYTES: u64 = 16 * 1024 * 1024;
#[derive(Debug)]
pub struct JournalError;
impl std::fmt::Display for JournalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "journal_failed")
    }
}
impl std::error::Error for JournalError {}
#[async_trait]
pub trait AuditSink: Send + Sync {
    async fn record(&self, event: Audit) -> Result<()>;
}
#[derive(Clone)]
pub struct Journal {
    directory: Arc<PathBuf>,
    store: Store,
    lock: Arc<Mutex<()>>,
}
impl Journal {
    pub async fn open(directory: PathBuf, store: Store) -> Result<Self> {
        std::fs::create_dir_all(&directory)?;
        private_dir(&directory)?;
        for file in std::fs::read_dir(&directory)? {
            let p = file?.path();
            if p.extension().is_some_and(|s| s == "tmp")
                && p.file_stem()
                    .is_some_and(|n| valid_name(&n.to_string_lossy()))
            {
                std::fs::remove_file(p)?;
            }
        }
        let journal = Self {
            directory: Arc::new(directory),
            store,
            lock: Arc::new(Mutex::new(())),
        };
        journal.flush().await?;
        Ok(journal)
    }
    pub async fn append(&self, entry: Entry) -> Result<()> {
        self.enqueue(entry, false).await
    }
    pub async fn commit(&self, entry: Entry) -> Result<()> {
        self.enqueue(entry, true).await
    }
    async fn enqueue(&self, entry: Entry, reserved: bool) -> Result<()> {
        let _lock = self.lock.lock().await;
        let dir = self.directory.clone();
        let bytes = serde_json::to_vec(&entry)?;
        let result = tokio::task::spawn_blocking(move || -> Result<()> {
            let size = std::fs::read_dir(&*dir)?
                .filter_map(|f| f.ok())
                .filter_map(|f| f.metadata().ok())
                .map(|m| m.len())
                .sum::<u64>();
            ensure!(
                size + bytes.len() as u64
                    <= if reserved {
                        MAX_BYTES
                    } else {
                        MAX_BYTES - RESERVED_BYTES
                    },
                "journal_full"
            );
            let name = format!(
                "{:020}-{}.json",
                chrono::Utc::now().timestamp_micros(),
                uuid::Uuid::new_v4()
            );
            let final_path = dir.join(&name);
            let pending = dir.join(format!("{name}.tmp"));
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&pending)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            std::fs::rename(pending, final_path)?;
            File::open(&*dir)?.sync_all()?;
            Ok(())
        })
        .await
        .map_err(|_| JournalError)?;
        if result.is_err() {
            return Err(JournalError.into());
        }
        self.drain().await.map_err(|_| JournalError.into())
    }
    async fn drain(&self) -> Result<()> {
        let mut files: Vec<PathBuf> = std::fs::read_dir(&*self.directory)?
            .filter_map(|f| f.ok())
            .map(|f| f.path())
            .filter(|p| {
                p.file_name()
                    .is_some_and(|n| valid_name(&n.to_string_lossy()))
            })
            .collect();
        files.sort();
        for file in files {
            let name = file
                .file_name()
                .context("spool filename")?
                .to_string_lossy();
            let id = name.get(21..name.len() - 5).context("spool id")?.to_owned();
            let entry: Entry = serde_json::from_slice(&std::fs::read(&file)?)?;
            self.store.apply(id, entry).await?;
            std::fs::remove_file(file)?;
            File::open(&*self.directory)?.sync_all()?;
        }
        Ok(())
    }
    pub async fn flush(&self) -> Result<()> {
        let _lock = self.lock.lock().await;
        self.drain().await.map_err(|_| JournalError.into())
    }
    pub fn sink(&self, id: &str, command: bool) -> Arc<dyn AuditSink> {
        Arc::new(JournalSink {
            journal: self.clone(),
            id: id.into(),
            command,
        })
    }
    pub fn directory(&self) -> &Path {
        &self.directory
    }
}
fn valid_name(name: &str) -> bool {
    name.len() == 62
        && name[..20].bytes().all(|c| c.is_ascii_digit())
        && name.as_bytes()[20] == b'-'
        && name.ends_with(".json")
        && uuid::Uuid::parse_str(&name[21..57]).is_ok()
}
struct JournalSink {
    journal: Journal,
    id: String,
    command: bool,
}
#[async_trait]
impl AuditSink for JournalSink {
    async fn record(&self, event: Audit) -> Result<()> {
        self.journal
            .commit(Entry::Audit {
                id: self.id.clone(),
                command: self.command,
                event,
            })
            .await
    }
}
