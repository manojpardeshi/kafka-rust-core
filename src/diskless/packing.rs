use super::catalog::{BatchRef, Catalog};
use super::pins::Pins;
use super::{STORAGE_ERROR, io_failure};
use bytes::Bytes;
use kafka_rust_core::blob::Blob;
use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

// One individually valid batch larger than the target gets a dedicated object.
const TARGET: usize = 4 * 1024 * 1024;
const DEFAULT_LINGER_MS: u64 = 3;
const MAX_BATCHES: usize = 128;

pub(crate) struct Pending(Receiver<Result<i64, i16>>);
impl Pending {
    pub(crate) fn wait(self) -> Result<i64, i16> {
        self.0.recv().unwrap_or(Err(STORAGE_ERROR))
    }
}

pub(super) struct Job {
    topic: String,
    partition: i32,
    batch: BatchRef,
    data: Bytes,
    reply: Sender<Result<i64, i16>>,
}

pub(super) struct Packer(SyncSender<Vec<Job>>);

impl Packer {
    pub(super) fn open(
        db: Arc<Catalog>,
        blobs: Arc<Blob>,
        pins: Arc<Pins>,
        #[cfg(feature = "diskless-crash-tests")] pause: Option<String>,
    ) -> io::Result<Self> {
        let linger = match std::env::var("KAFKA_PACK_LINGER_MS") {
            Err(std::env::VarError::NotPresent) => DEFAULT_LINGER_MS,
            value => value
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|ms| *ms <= 250)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "KAFKA_PACK_LINGER_MS must be 0..250",
                    )
                })?,
        };
        let linger = Duration::from_millis(linger);
        let (sender, queue) = mpsc::sync_channel(4);
        thread::Builder::new().name("blob-pack".into()).spawn(move || {
            let mut waiting = VecDeque::new();
            loop {
                if waiting.is_empty() {
                    let Ok(request) = queue.recv() else { break };
                    waiting.extend(request);
                }
                let mut group = gather(&mut waiting,&queue,linger);
                let key = format!("{}/{}.batch", db.cluster_id, Uuid::new_v4());
                let uploaded = (|| {
                    let mut guard = pins.pin()?;
                    guard.register(&key)?;
                    let mut bytes = Vec::with_capacity(group.iter().map(|j| j.data.len()).sum());
                    for job in &mut group {
                        job.batch.key.clone_from(&key);
                        job.batch.object_offset = bytes.len() as i64;
                        bytes.extend_from_slice(&job.data);
                    }
                    blobs.put_new(&key,&bytes)?;
                    #[cfg(feature="diskless-crash-tests")]
                    if pause.is_some() {
                        eprintln!("DISKLESS_UPLOADED object={key} batches={} bytes={}",group.len(),bytes.len());
                    }
                    Ok(guard)
                })().map_err(io_failure);
                // Keep the pin until every publication has committed or failed.
                for job in group {
                    let result = match &uploaded {
                        Err(code) => Err(*code),
                        Ok(_) => {
                            #[cfg(feature="diskless-crash-tests")]
                            at_boundary(pause.as_deref(),"after-upload",&job.batch);
                            let offset = db.publish(&job.topic,job.partition,&job.batch);
                            #[cfg(feature="diskless-crash-tests")]
                            if let Ok(base) = offset {
                                eprintln!("DISKLESS_PUBLISHED pid={} epoch={} sequence={} base={base}",
                                    job.batch.producer_id,job.batch.epoch,job.batch.sequence);
                                at_boundary(pause.as_deref(),"after-commit",&job.batch);
                            }
                            offset
                        }
                    };
                    let _ = job.reply.send(result);
                }
            }
        })?;
        Ok(Self(sender))
    }

    pub(super) fn job(
        topic: String,
        partition: i32,
        batch: BatchRef,
        data: Bytes,
    ) -> (Job, Pending) {
        let (reply, wait) = mpsc::channel();
        (
            Job {
                topic,
                partition,
                batch,
                data,
                reply,
            },
            Pending(wait),
        )
    }

    pub(super) fn enqueue(&self, jobs: Vec<Job>) {
        if !jobs.is_empty() {
            // A disconnected worker drops the replies. Pending::wait reports the error.
            let _ = self.0.send(jobs);
        }
    }
}

fn gather(waiting: &mut VecDeque<Job>, queue: &Receiver<Vec<Job>>, linger: Duration) -> Vec<Job> {
    let until = Instant::now() + linger;
    let first = waiting.pop_front().unwrap();
    let mut size = first.data.len();
    let mut group = vec![first];
    while group.len() < MAX_BATCHES && size < TARGET {
        if waiting.is_empty() {
            let Some(left) = until.checked_duration_since(Instant::now()) else {
                break;
            };
            let Ok(request) = queue.recv_timeout(left) else {
                break;
            };
            waiting.extend(request);
        }
        if waiting.front().unwrap().data.len() > TARGET - size {
            break;
        }
        let next = waiting.pop_front().unwrap();
        size += next.data.len();
        group.push(next);
    }
    group
}

#[cfg(feature = "diskless-crash-tests")]
fn at_boundary(pause: Option<&str>, boundary: &str, b: &BatchRef) {
    if b.sequence == 1 && pause == Some(boundary) {
        eprintln!(
            "DISKLESS_PAUSED {boundary} pid={} epoch={} sequence={} object={}",
            b.producer_id, b.epoch, b.sequence, b.key
        );
        loop {
            thread::park();
        }
    }
}
