//! Payloads become visible only through a committed PostgreSQL manifest entry.
mod blob;
mod catalog;

use crate::broker::{Topic, valid_name};
use crate::storage::batch;
use blob::Blob;
use catalog::{BatchRef, Catalog, Stored};
use sha2::{Digest, Sha256};
use std::env;
use std::io;
use uuid::Uuid;

const STORAGE_ERROR: i16 = 56;
const UNKNOWN_PARTITION: i16 = 3;

pub struct Diskless {
    blobs: Blob,
    db: Catalog,
    #[cfg(feature = "diskless-crash-tests")]
    pause: Option<String>,
}

fn io_failure(e: io::Error) -> i16 {
    eprintln!("diskless object operation failed: {}", e.kind());
    STORAGE_ERROR
}

fn check_partition(partition: i32) -> Result<(), i16> {
    if partition == 0 {
        Ok(())
    } else {
        Err(UNKNOWN_PARTITION)
    }
}

impl Diskless {
    pub fn open(branch: &str) -> io::Result<Self> {
        let url = env::var("KAFKA_POSTGRES_URL").map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "KAFKA_POSTGRES_URL is required",
            )
        })?;
        let blobs = Blob::open()?;
        let db = Catalog::open_branch(&url, &blobs.identity(), branch)?;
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
        Ok(Self {
            blobs,
            db,
            #[cfg(feature = "diskless-crash-tests")]
            pause,
        })
    }

    pub fn cluster_id(&self) -> &str {
        &self.db.cluster_id
    }

    pub fn topics(&self) -> Result<Vec<Topic>, i16> {
        self.db.topics()
    }

    pub fn create(&self, name: &str, partitions: i32, validate_only: bool) -> Result<Topic, i16> {
        if !valid_name(name) {
            return Err(17);
        }
        if !matches!(partitions, -1 | 1) {
            return Err(37);
        }
        self.db.create(name, validate_only)
    }

    pub fn init_producer(&self) -> Result<(i64, i16), i16> {
        self.db.init_producer()
    }

    pub fn append(&self, name: &str, partition: i32, data: &[u8]) -> Result<i64, i16> {
        check_partition(partition)?;
        let summary = batch::validate(data, |_, _| ()).map_err(|e| {
            if e.kind() == io::ErrorKind::Unsupported {
                76i16
            } else {
                2
            }
        })?;
        let batch = BatchRef {
            key: format!("{}/{}.batch", self.cluster_id(), Uuid::new_v4()),
            digest: Sha256::digest(data).into(),
            size: i32::try_from(data.len()).map_err(|_| 10i16)?,
            count: summary.count,
            producer_id: i64::from_be_bytes(data[43..51].try_into().unwrap()),
            epoch: i16::from_be_bytes(data[51..53].try_into().unwrap()),
            sequence: i32::from_be_bytes(data[53..57].try_into().unwrap()),
        };
        // Do not create an orphan for an unknown topic. Publication rechecks the
        // partition and producer under its database lock.
        self.db.end(name)?;
        self.blobs.put_new(&batch.key, data).map_err(io_failure)?;
        #[cfg(feature = "diskless-crash-tests")]
        self.at_boundary("after-upload", &batch);
        let offset = self.db.publish(name, &batch)?;
        #[cfg(feature = "diskless-crash-tests")]
        {
            eprintln!(
                "DISKLESS_PUBLISHED pid={} epoch={} sequence={} base={offset}",
                batch.producer_id, batch.epoch, batch.sequence
            );
            self.at_boundary("after-commit", &batch);
        }
        Ok(offset)
    }

    #[cfg(feature = "diskless-crash-tests")]
    fn at_boundary(&self, boundary: &str, b: &BatchRef) {
        if b.sequence == 1 && self.pause.as_deref() == Some(boundary) {
            eprintln!(
                "DISKLESS_PAUSED {boundary} pid={} epoch={} sequence={} object={}",
                b.producer_id, b.epoch, b.sequence, b.key
            );
            loop {
                std::thread::park();
            }
        }
    }

    fn read(&self, item: &Stored) -> Result<Vec<u8>, i16> {
        let mut data = self.blobs.get(&item.key).map_err(io_failure)?;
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
    ) -> Result<(i64, Vec<u8>), i16> {
        check_partition(p)?;
        let (end, refs) = self.db.refs(name, offset, max_bytes)?;
        let mut records = Vec::new();
        for item in refs {
            records.extend(self.read(&item)?);
        }
        Ok((end, records))
    }

    pub fn end_offset(&self, name: &str, p: i32) -> Result<i64, i16> {
        check_partition(p)?;
        self.db.end(name)
    }

    pub fn offset_at(&self, name: &str, p: i32, timestamp: i64) -> Result<(i64, i64), i16> {
        let end = self.end_offset(name, p)?;
        let mut offset = 0;
        while offset < end {
            let (_, refs) = self.db.refs(name, offset, 1024 * 1024)?;
            if refs.is_empty() {
                return Err(STORAGE_ERROR);
            }
            for item in refs {
                if item.base >= end {
                    return Ok((-1, -1));
                }
                let bytes = self.read(&item)?;
                let mut found = None;
                let summary = batch::validate(&bytes, |delta, ts| {
                    if ts >= timestamp && found.is_none() {
                        found = Some((ts, item.base + i64::from(delta)));
                    }
                })
                .map_err(|_| STORAGE_ERROR)?;
                if let Some(pair) = found {
                    return Ok(pair);
                }
                offset = item.base + i64::from(summary.count);
            }
        }
        Ok((-1, -1))
    }
}
