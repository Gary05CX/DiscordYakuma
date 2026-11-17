//! Bounded global admission, FIFO lanes keyed to the actual shared history.
use futures_util::future::BoxFuture;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

pub const ACTIVE_LIMIT: usize = 8;
pub const QUEUE_LIMIT: usize = 64;
/// Same-key waiters must leave at least this many admission slots for new keys.
pub const NEW_KEY_RESERVE: usize = ACTIVE_LIMIT;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejected {
    Busy,
    Closed,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Completion {
    Finished,
    Failed,
    TimedOut,
    Cancelled,
}
pub struct Ticket {
    pub cancel: CancellationToken,
    pub done: oneshot::Receiver<Completion>,
}
struct AdmissionHold {
    _permit: OwnedSemaphorePermit,
    key: String,
    counts: Arc<Mutex<HashMap<String, usize>>>,
}
impl Drop for AdmissionHold {
    fn drop(&mut self) {
        if let Ok(mut counts) = self.counts.lock() {
            if let Some(n) = counts.get_mut(&self.key) {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    counts.remove(&self.key);
                }
            }
        }
    }
}
struct Job {
    key: String,
    future: BoxFuture<'static, anyhow::Result<()>>,
    timeout: Duration,
    cancel: CancellationToken,
    done: oneshot::Sender<Completion>,
    _admission: AdmissionHold,
}
#[derive(Clone)]
pub struct Scheduler {
    tx: mpsc::Sender<Job>,
    admission: Arc<Semaphore>,
    counts: Arc<Mutex<HashMap<String, usize>>>,
    stop: CancellationToken,
}
impl Scheduler {
    pub fn new() -> Self {
        let (tx, mut rx) = mpsc::channel::<Job>(ACTIVE_LIMIT + QUEUE_LIMIT);
        let stop = CancellationToken::new();
        let shutdown = stop.clone();
        tokio::spawn(async move {
            let mut pending = VecDeque::<Job>::new();
            let mut lanes = HashSet::new();
            let mut running = JoinSet::new();
            loop {
                while running.len() < ACTIVE_LIMIT {
                    let Some(index) = pending.iter().position(|j| !lanes.contains(&j.key)) else {
                        break;
                    };
                    let job = pending.remove(index).expect("known index");
                    lanes.insert(job.key.clone());
                    let shutdown = shutdown.clone();
                    running.spawn(async move {
                        // Catch panics inside the future so the channel lane is always released.
                        use futures_util::FutureExt;
                        let result=tokio::select! {
                            biased;
                            _=shutdown.cancelled()=>Completion::Cancelled,
                            _=job.cancel.cancelled()=>Completion::Cancelled,
                            value=tokio::time::timeout(job.timeout,std::panic::AssertUnwindSafe(job.future).catch_unwind())=>match value {
                                Ok(Ok(Ok(())))=>Completion::Finished,
                                Ok(Ok(Err(_)))|Ok(Err(_))=>Completion::Failed,
                                Err(_)=>Completion::TimedOut,
                            }
                        };
                        let _=job.done.send(result);
                        (job.key,job._admission)
                    });
                }
                if shutdown.is_cancelled() {
                    rx.close();
                    while let Ok(job) = rx.try_recv() {
                        let _ = job.done.send(Completion::Cancelled);
                    }
                    for job in pending.drain(..) {
                        let _ = job.done.send(Completion::Cancelled);
                    }
                }
                if rx.is_closed() && pending.is_empty() && running.is_empty() {
                    break;
                }
                tokio::select! {
                    biased;
                    Some(result)=running.join_next(),if !running.is_empty()=>{
                        if let Ok((key,_permit))=result {lanes.remove(&key);}
                    },
                    item=rx.recv(),if !rx.is_closed() || !rx.is_empty()=>{if let Some(job)=item{pending.push_back(job);}},
                    _=shutdown.cancelled(),if !rx.is_closed()=>{},
                    else=>break,
                }
            }
        });
        Self {
            tx,
            admission: Arc::new(Semaphore::new(ACTIVE_LIMIT + QUEUE_LIMIT)),
            counts: Arc::new(Mutex::new(HashMap::new())),
            stop,
        }
    }
    pub fn submit(
        &self,
        key: String,
        timeout: Duration,
        future: BoxFuture<'static, anyhow::Result<()>>,
    ) -> Result<Ticket, Rejected> {
        if self.stop.is_cancelled() {
            return Err(Rejected::Closed);
        }
        let admission = {
            let mut counts = self.counts.lock().expect("admission counts");
            let already = counts.get(&key).copied().unwrap_or(0) > 0;
            if already && self.admission.available_permits() <= NEW_KEY_RESERVE {
                return Err(Rejected::Busy);
            }
            let admission = self
                .admission
                .clone()
                .try_acquire_owned()
                .map_err(|_| Rejected::Busy)?;
            *counts.entry(key.clone()).or_insert(0) += 1;
            admission
        };
        let (done, receiver) = oneshot::channel();
        let cancel = CancellationToken::new();
        let hold = AdmissionHold {
            _permit: admission,
            key: key.clone(),
            counts: self.counts.clone(),
        };
        self.tx
            .try_send(Job {
                key,
                future,
                timeout,
                cancel: cancel.clone(),
                done,
                _admission: hold,
            })
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => Rejected::Busy,
                mpsc::error::TrySendError::Closed(_) => Rejected::Closed,
            })?;
        Ok(Ticket {
            cancel,
            done: receiver,
        })
    }
    pub fn shutdown(&self) {
        self.stop.cancel();
    }
    pub fn available(&self) -> usize {
        self.admission.available_permits()
    }
}
impl Default for Scheduler {
    fn default() -> Self {
        Self::new()
    }
}
