use super::{Diskless, MAX_BATCHES, OBJECT_TARGET_BYTES};
use crate::storage::batch;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::io;
use uuid::Uuid;

pub(super) struct MirrorBatch {
    pub base: i64,
    pub next: i64,
    pub leader_epoch: i32,
    pub object_offset: i64,
    pub size: i32,
    pub digest: [u8; 32],
    pub summary: batch::Summary,
}

impl MirrorBatch {
    fn parse(expected: i64, object_offset: i64, raw: &[u8]) -> io::Result<Self> {
        // Validates CRC32C, dense record deltas and a complete single batch,
        // including compressed records. Transaction and control batches fail.
        let summary = batch::validate(raw, |_, _| {})?;
        let base = i64::from_be_bytes(raw[..8].try_into().unwrap());
        if base != expected || base < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("source batch starts at {base}, expected {expected}"),
            ));
        }
        let leader_epoch = i32::from_be_bytes(raw[12..16].try_into().unwrap());
        if leader_epoch < 0 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "source batch has no leader epoch",
            ));
        }
        let next = base.checked_add(i64::from(summary.count)).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "source batch offset overflow")
        })?;
        Ok(Self {
            base,
            next,
            leader_epoch,
            object_offset,
            size: i32::try_from(raw.len()).unwrap(), // bounded by batch::validate
            digest: Sha256::digest(raw).into(),
            summary,
        })
    }
}

impl Diskless {
    pub(crate) fn mirror_positions(
        &self,
        name: &str,
        source_cluster: &str,
        source_topic: Uuid,
        bounds: &[(i64, i64)],
    ) -> io::Result<Vec<i64>> {
        self.db
            .mirror_positions(name, source_cluster, source_topic, bounds)
    }

    /// The proof stays in the manifest after retention removes its object.
    pub(crate) fn mirror_tail(
        &self,
        name: &str,
        partition: i32,
    ) -> io::Result<Option<(i64, i32, [u8; 32])>> {
        self.db.mirror_tail(name, partition)
    }

    pub(crate) fn mirror_append_batches(
        &self,
        name: &str,
        source_topic: Uuid,
        partition: i32,
        expected: i64,
        batches: &[Bytes],
    ) -> io::Result<i64> {
        if self.db.is_child() {
            return Err(io::Error::other("mirroring requires the root catalog"));
        }
        if batches.is_empty() || batches.len() > MAX_BATCHES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid mirror pack size",
            ));
        }
        let size = batches
            .iter()
            .try_fold(0usize, |n, b| n.checked_add(b.len()))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "mirror pack size overflow")
            })?;
        if batches.len() > 1 && size > OBJECT_TARGET_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mirror pack exceeds byte limit",
            ));
        }
        let mut manifests = Vec::with_capacity(batches.len());
        let mut next = expected;
        let mut offset = 0;
        for raw in batches {
            let batch = MirrorBatch::parse(next, offset, raw)?;
            next = batch.next;
            offset += i64::from(batch.size);
            manifests.push(batch);
        }
        let key = format!("{}/{}.batch", self.db.cluster_id, Uuid::new_v4());
        let mut pin = self.readers.pin()?;
        pin.register(&key)?;
        if let [one] = batches {
            self.blobs.put_new(&key, one)?;
        } else {
            let mut contents = Vec::with_capacity(size);
            for raw in batches {
                contents.extend_from_slice(raw);
            }
            self.blobs.put_new(&key, &contents)?;
        }
        self.db
            .publish_mirror(name, source_topic, partition, &key, &manifests)
    }
}
