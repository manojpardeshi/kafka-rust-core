//! Payloads become visible only through a committed PostgreSQL manifest entry.
mod packing;
mod pins;
pub(crate) use packing::Pending;
pub(crate) mod catalog;

use crate::broker::Topic;
use crate::storage::batch;
use bytes::Bytes;
use catalog::{BatchRef, Catalog, Stored};
use kafka_rust_core::blob::Blob;
use sha2::{Digest, Sha256};
use std::env;
use std::io;
use std::sync::Arc;

const STORAGE_ERROR: i16 = 56;

pub struct Diskless {
    blobs: Arc<Blob>,
    pub(crate) db: Arc<Catalog>,
    packer: packing::Packer,
    readers: Arc<pins::Pins>,
}

fn io_failure(e: io::Error) -> i16 {
    eprintln!("diskless object operation failed: {}", e.kind());
    STORAGE_ERROR
}

impl Diskless {
    pub fn open(branch: &str) -> io::Result<Self> {
        let url = env::var("KAFKA_POSTGRES_URL").map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "KAFKA_POSTGRES_URL is required",
            )
        })?;
        let blobs = Arc::new(Blob::open()?);
        let db = Arc::new(Catalog::open_branch(&url, &blobs.identity(), branch)?);
        #[cfg(feature = "diskless-crash-tests")]
        let pause = env::var("KAFKA_TEST_PAUSE_AT").ok();
        #[cfg(feature = "diskless-crash-tests")]
        if pause
            .as_deref()
            .is_some_and(|v| !matches!(v, "after-upload" | "after-commit"))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unknown test pause boundary",
            ));
        }
        let readers = pins::Pins::new(&url)?;
        let packer = packing::Packer::open(
            db.clone(),
            blobs.clone(),
            readers.clone(),
            #[cfg(feature = "diskless-crash-tests")]
            pause,
        )?;
        Ok(Self {
            blobs,
            db,
            packer,
            readers,
        })
    }

    pub fn cluster_id(&self) -> &str {
        &self.db.cluster_id
    }

    pub fn topics(&self) -> Result<Vec<Topic>, i16> {
        self.db.topics()
    }

    pub fn create(&self, name: &str, partitions: i32, validate_only: bool) -> Result<Topic, i16> {
        self.db.create(name, partitions, validate_only)
    }

    pub fn init_producer(&self) -> Result<(i64, i16), i16> {
        self.db.init_producer()
    }

    pub fn submit(&self, requests: Vec<(String, i32, Bytes)>) -> Vec<Result<Pending, i16>> {
        let mut jobs = Vec::new();
        let replies = requests
            .into_iter()
            .map(|(name, partition, data)| {
                let (job, pending) = self.prepare(name, partition, data)?;
                jobs.push(job);
                Ok(pending)
            })
            .collect();
        self.packer.enqueue(jobs);
        replies
    }

    fn prepare(
        &self,
        name: String,
        partition: i32,
        data: Bytes,
    ) -> Result<(packing::Job, Pending), i16> {
        // Reject unknown partitions before uploading an object. Publication rechecks the head.
        self.db.end(&name, partition)?;
        let summary = batch::validate(&data, |_, _| ()).map_err(|e| {
            if e.kind() == io::ErrorKind::Unsupported {
                76i16
            } else {
                2
            }
        })?;
        let batch = BatchRef {
            key: String::new(),
            object_offset: 0,
            max_timestamp: summary.max_timestamp,
            digest: Sha256::digest(&data).into(),
            size: i32::try_from(data.len()).map_err(|_| 10i16)?,
            count: summary.count,
            producer_id: i64::from_be_bytes(data[43..51].try_into().unwrap()),
            epoch: i16::from_be_bytes(data[51..53].try_into().unwrap()),
            sequence: i32::from_be_bytes(data[53..57].try_into().unwrap()),
        };
        Ok(packing::Packer::job(name, partition, batch, data))
    }

    fn read(&self, item: &Stored) -> Result<Vec<u8>, i16> {
        let mut data = self
            .blobs
            .get_range(&item.key, item.object_offset as u64, item.size as u64)
            .map_err(io_failure)?;
        if data.len() != item.size as usize
            || data.len() < 61
            || Sha256::digest(&data)[..] != item.digest
        {
            return Err(STORAGE_ERROR);
        }
        data[..8].copy_from_slice(&item.base.to_be_bytes());
        data[12..16].copy_from_slice(&0i32.to_be_bytes());
        Ok(data)
    }

    pub fn fetch(
        &self,
        name: &str,
        p: i32,
        offset: i64,
        max_bytes: usize,
    ) -> Result<(i64, i64, Vec<u8>), i16> {
        let _reader = self.readers.pin().map_err(io_failure)?;
        let (start, end, refs) = self.db.visible_refs(name, p, offset, max_bytes)?;
        let mut records = Vec::new();
        for item in refs {
            records.extend(self.read(&item)?);
        }
        Ok((start, end, records))
    }

    pub fn end_offset(&self, name: &str, p: i32) -> Result<i64, i16> {
        self.db.end(name, p)
    }

    pub fn offset_at(&self, name: &str, p: i32, timestamp: i64) -> Result<(i64, i64), i16> {
        let _reader = self.readers.pin().map_err(io_failure)?;
        let end = self.end_offset(name, p)?;
        let mut from = 0;
        while let Some(candidate) = self.db.timestamp_candidate(name, p, from, end, timestamp)? {
            let base = candidate.stored.base;
            let bytes = self.read(&candidate.stored)?;
            let mut found = None;
            let summary = batch::validate(&bytes, |delta, ts| {
                if ts >= timestamp && found.is_none() {
                    found = Some((ts, delta));
                }
            })
            .map_err(|_| STORAGE_ERROR)?;
            if summary.count != candidate.count
                || candidate
                    .max_timestamp
                    .is_some_and(|max| max != summary.max_timestamp)
            {
                return Err(STORAGE_ERROR);
            }
            if candidate.max_timestamp.is_none() {
                self.db
                    .backfill_timestamp(&candidate, summary.max_timestamp)?;
            }
            if let Some((ts, delta)) = found {
                return Ok((ts, base.checked_add(i64::from(delta)).ok_or(STORAGE_ERROR)?));
            }
            from = base
                .checked_add(i64::from(candidate.count))
                .ok_or(STORAGE_ERROR)?;
        }
        Ok((-1, -1))
    }
}

#[cfg(test)]
mod object_tests;
