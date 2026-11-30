use super::{Diskless, MAX_BATCHES, OBJECT_TARGET_BYTES};
use crate::storage::batch;
use bytes::Bytes;
use kafka_rust_core::catalog_db::database_error;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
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

/// The PostgreSQL session that owns the advisory lock also publishes every
/// manifest. Losing the session fences the old worker even if an upload completes.
pub(crate) struct MirrorWriter<'a> {
    store: &'a Diskless,
    name: &'a str,
    session: postgres::Client,
}

impl Diskless {
    pub(crate) fn mirror_writer<'a>(&'a self, name: &'a str) -> io::Result<MirrorWriter<'a>> {
        if self.db.is_child() || !crate::broker::valid_name(name) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mirror requires a valid root topic",
            ));
        }
        let mut session = self.db.mirror_session(name)?;
        // Bound waits for catalog locks while retaining ownership between polls.
        session
            .batch_execute("SET statement_timeout = '30s'")
            .map_err(database_error)?;
        Ok(MirrorWriter {
            store: self,
            name,
            session,
        })
    }
}

impl MirrorWriter<'_> {
    pub(crate) fn check(&mut self) -> io::Result<()> {
        self.session
            .simple_query("SELECT 1")
            .map_err(database_error)?;
        Ok(())
    }

    pub(crate) fn exists(&mut self) -> io::Result<bool> {
        Ok(self
            .session
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM kafka_diskless.topics WHERE name=$1)",
                &[&self.name],
            )
            .map_err(database_error)?
            .get(0))
    }

    pub(crate) fn positions(
        &mut self,
        source_cluster: &str,
        source_topic: Uuid,
        bounds: &[(i64, i64)],
    ) -> io::Result<Vec<i64>> {
        self.store.db.mirror_positions(
            &mut self.session,
            self.name,
            source_cluster,
            source_topic,
            bounds,
        )
    }

    /// The proof stays in the manifest after retention removes its object.
    pub(crate) fn tail(&mut self, partition: i32) -> io::Result<Option<(i64, i32, [u8; 32])>> {
        self.store
            .db
            .mirror_tail(&mut self.session, self.name, partition)
    }

    pub(crate) fn append(
        &mut self,
        source_topic: Uuid,
        batches: &[(i32, i64, Bytes)],
    ) -> io::Result<()> {
        if batches.is_empty() || batches.len() > MAX_BATCHES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid mirror pack size",
            ));
        }
        let mut partitions: BTreeMap<i32, Vec<MirrorBatch>> = BTreeMap::new();
        let mut size = 0;
        for (partition, expected, raw) in batches {
            let manifests = partitions.entry(*partition).or_default();
            if manifests.last().is_some_and(|last| last.next != *expected) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "noncontiguous source batches in mirror pack",
                ));
            }
            let batch = MirrorBatch::parse(*expected, size as i64, raw)?;
            size += batch.size as usize;
            if batches.len() > 1 && size > OBJECT_TARGET_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "mirror pack exceeds byte limit",
                ));
            }
            manifests.push(batch);
        }
        let contents = if let [(_, _, one)] = batches {
            one.clone()
        } else {
            let mut contents = Vec::with_capacity(size);
            for (_, _, raw) in batches {
                contents.extend_from_slice(raw);
            }
            contents.into()
        };
        let key = format!("{}/{}.batch", self.store.db.cluster_id, Uuid::new_v4());
        // A failed/ambiguous upload is tracked by inventory and reclaimed by GC.
        let mut pin = self.store.readers.pin()?;
        pin.register(&key)?;
        self.store.blobs.put_packed(&key, contents)?;
        self.store.db.publish_mirror(
            &mut self.session,
            self.name,
            source_topic,
            &key,
            &partitions,
        )
    }
}
