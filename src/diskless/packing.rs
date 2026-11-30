use super::catalog::{BatchRef, Catalog};
use super::pins::{Pin, Pins};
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
pub(crate) const OBJECT_TARGET_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_LINGER_MS: u64 = 3;
pub(crate) const MAX_BATCHES: usize = 128;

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

pub(crate) fn pack_linger() -> io::Result<Duration> {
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
    Ok(Duration::from_millis(linger))
}

impl Packer {
    pub(super) fn open(
        db: Arc<Catalog>,
        blobs: Arc<Blob>,
        pins: Arc<Pins>,
        #[cfg(feature = "diskless-crash-tests")] pause: Option<String>,
    ) -> io::Result<Self> {
        let linger = pack_linger()?;
        let (sender, queue) = mpsc::sync_channel(4);
        // A rendezvous allows exactly one group to gather/upload while the
        // preceding one publishes. Handoffs and publications stay in FIFO order.
        let (ready, uploaded) = mpsc::sync_channel::<(Vec<Job>, Result<Pin, i16>)>(0);
        let cluster_id = db.cluster_id.clone();
        #[cfg(feature = "diskless-crash-tests")]
        let trace_upload = pause.is_some();
        thread::Builder::new()
            .name("blob-publish".into())
            .spawn(move || {
                for (group, pin) in uploaded {
                    let offsets = match &pin {
                        Err(code) => Err(*code),
                        Ok(_) => {
                            #[cfg(feature = "diskless-crash-tests")]
                            for job in &group {
                                at_boundary(pause.as_deref(), "after-upload", &job.batch);
                            }
                            let requests: Vec<_> = group
                                .iter()
                                .map(|j| (j.topic.as_str(), j.partition, &j.batch))
                                .collect();
                            db.publish_group(&requests)
                        }
                    };
                    for (i, job) in group.into_iter().enumerate() {
                        let result = match &offsets {
                            Ok(offsets) => offsets[i],
                            Err(code) => Err(*code),
                        };
                        #[cfg(feature = "diskless-crash-tests")]
                        if let Ok(base) = result {
                            eprintln!(
                                "DISKLESS_PUBLISHED pid={} epoch={} sequence={} base={base}",
                                job.batch.producer_id, job.batch.epoch, job.batch.sequence
                            );
                            at_boundary(pause.as_deref(), "after-commit", &job.batch);
                        }
                        let _ = job.reply.send(result);
                    }
                    drop(pin);
                }
            })?;
        thread::Builder::new()
            .name("blob-pack".into())
            .spawn(move || {
                let mut waiting = VecDeque::new();
                loop {
                    if waiting.is_empty() {
                        let Ok(request) = queue.recv() else { break };
                        waiting.extend(request);
                    }
                    let mut group = gather(&mut waiting, &queue, linger);
                    let key = format!("{cluster_id}/{}.batch", Uuid::new_v4());
                    let pin = (|| {
                        let mut guard = pins.pin()?;
                        guard.register(&key)?;
                        let bytes = pack(&key, &mut group);
                        #[cfg(feature = "diskless-crash-tests")]
                        let size = bytes.len();
                        blobs.put_packed(&key, bytes)?;
                        #[cfg(feature = "diskless-crash-tests")]
                        if trace_upload {
                            eprintln!(
                                "DISKLESS_UPLOADED object={key} batches={} bytes={size}",
                                group.len()
                            );
                        }
                        Ok(guard)
                    })()
                    .map_err(io_failure);
                    if ready.send((group, pin)).is_err() {
                        break;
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

fn pack(key: &str, jobs: &mut [Job]) -> Bytes {
    if let [job] = jobs {
        job.batch.key = key.to_owned();
        job.batch.object_offset = 0;
        return std::mem::take(&mut job.data);
    }
    let mut bytes = Vec::with_capacity(jobs.iter().map(|j| j.data.len()).sum());
    for job in jobs {
        job.batch.key = key.to_owned();
        job.batch.object_offset = bytes.len() as i64;
        bytes.extend_from_slice(&std::mem::take(&mut job.data));
    }
    Bytes::from(bytes)
}

fn gather(waiting: &mut VecDeque<Job>, queue: &Receiver<Vec<Job>>, linger: Duration) -> Vec<Job> {
    let until = Instant::now() + linger;
    let first = waiting.pop_front().unwrap();
    let mut size = first.data.len();
    let mut group = vec![first];
    while group.len() < MAX_BATCHES && size < OBJECT_TARGET_BYTES {
        if waiting.is_empty() {
            let Some(left) = until.checked_duration_since(Instant::now()) else {
                break;
            };
            let Ok(request) = queue.recv_timeout(left) else {
                break;
            };
            waiting.extend(request);
        }
        if waiting.front().unwrap().data.len() > OBJECT_TARGET_BYTES - size {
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
