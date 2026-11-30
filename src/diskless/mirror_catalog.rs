use super::{Catalog, MAX_PARTITIONS, database_error, seal_committed_roots, valid_name};
use crate::diskless::mirror::MirrorBatch;
use postgres::{Client, Transaction};
use std::collections::BTreeMap;
use std::io;
use uuid::Uuid;

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

impl Catalog {
    pub(in crate::diskless) fn mirror_session(&self, name: &str) -> io::Result<Client> {
        let mut session = kafka_rust_core::catalog_db::connect(&self.config)?;
        let row = session
            .query_one(
                "SELECT cluster_id::text, pg_try_advisory_lock(hashtextextended($1, 2))
             FROM kafka_diskless.cluster WHERE singleton",
                &[&name],
            )
            .map_err(database_error)?;
        if row.get::<_, &str>(0) != self.cluster_id {
            return Err(invalid("mirror catalog identity changed"));
        }
        if !row.get::<_, bool>(1) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("another mirror worker already holds the lock for topic {name}"),
            ));
        }
        Ok(session)
    }
    pub(in crate::diskless) fn mirror_positions(
        &self,
        client: &mut Client,
        name: &str,
        source_cluster: &str,
        source_topic: Uuid,
        bounds: &[(i64, i64)],
    ) -> io::Result<Vec<i64>> {
        if self.is_child() {
            return Err(invalid("mirroring requires the root catalog"));
        }
        if !valid_name(name) || source_cluster.is_empty() || source_topic.is_nil() {
            return Err(invalid(
                "invalid mirror topic name or missing source identity",
            ));
        }
        if source_cluster == self.cluster_id {
            return Err(invalid("source and mirror cluster IDs match"));
        }
        if bounds.is_empty()
            || bounds.len() > MAX_PARTITIONS as usize
            || bounds.iter().any(|&(start, end)| start < 0 || end < start)
        {
            return Err(invalid("invalid source partition bounds"));
        }
        let mut tx = client.transaction().map_err(database_error)?;
        let id = Uuid::new_v4();
        let created = tx
            .execute(
                "INSERT INTO kafka_diskless.topics (id, name, source_cluster_id, source_topic_id)
             VALUES ($1,$2,$3,$4) ON CONFLICT (name) DO NOTHING",
                &[&id, &name, &source_cluster, &source_topic],
            )
            .map_err(database_error)?;
        if created == 1 {
            let ids: Vec<_> = bounds.iter().map(|_| Uuid::new_v4()).collect();
            let starts: Vec<_> = bounds.iter().map(|&(start, _)| start).collect();
            tx.execute(
                "INSERT INTO kafka_diskless.root_partitions
                 (id, topic_id, partition_index, start_offset, next_offset)
                 SELECT p.id,$1,(p.ordinality-1)::integer,p.start,p.start
                 FROM unnest($2::uuid[], $3::bigint[]) WITH ORDINALITY AS p(id,start,ordinality)",
                &[&id, &ids, &starts],
            )
            .map_err(database_error)?;
            tx.commit().map_err(database_error)?;
            seal_committed_roots(client, &ids);
            return Ok(starts);
        }

        let topic = tx.query_one(
            "SELECT id,source_cluster_id,source_topic_id FROM kafka_diskless.topics WHERE name=$1",
            &[&name],
        ).map_err(database_error)?;
        if topic.get::<_, Option<&str>>(1).is_none() {
            return Err(invalid("existing root topic is not a mirror"));
        }
        if topic.get::<_, Option<&str>>(1) != Some(source_cluster)
            || topic.get::<_, Option<Uuid>>(2) != Some(source_topic)
        {
            return Err(invalid("mirror source cluster or topic ID changed"));
        }
        let id: Uuid = topic.get(0);
        let rows = tx
            .query(
                "SELECT partition_index,next_offset FROM kafka_diskless.root_partitions
             WHERE topic_id=$1 ORDER BY partition_index",
                &[&id],
            )
            .map_err(database_error)?;
        if rows.len() != bounds.len() {
            return Err(invalid("mirror source partition count changed"));
        }
        let mut positions = Vec::with_capacity(rows.len());
        for (i, (row, &(start, end))) in rows.iter().zip(bounds).enumerate() {
            let next: i64 = row.get(1);
            if row.get::<_, i32>(0) != i as i32 {
                return Err(invalid("incomplete mirror partition catalog"));
            }
            if next < start {
                return Err(invalid(format!(
                    "source retention gap in {name}[{i}]: mirror needs {next}, earliest is {start}"
                )));
            }
            if next > end {
                return Err(invalid(format!(
                    "source truncated in {name}[{i}]: mirror head is {next}, source end is {end}"
                )));
            }
            positions.push(next);
        }
        tx.commit().map_err(database_error)?;
        Ok(positions)
    }

    pub(in crate::diskless) fn mirror_tail(
        &self,
        client: &mut Client,
        name: &str,
        partition: i32,
    ) -> io::Result<Option<(i64, i32, [u8; 32])>> {
        if self.is_child() {
            return Err(invalid("mirroring requires the root catalog"));
        }
        let row = client.query_opt(
            "SELECT p.start_offset,p.next_offset,b.base_offset,b.record_count,b.source_leader_epoch,b.digest
             FROM kafka_diskless.topics t JOIN kafka_diskless.root_partitions p ON p.topic_id=t.id
             LEFT JOIN LATERAL (
                SELECT base_offset,record_count,source_leader_epoch,digest FROM kafka_diskless.batches
                WHERE partition_id=p.id ORDER BY base_offset DESC LIMIT 1
             ) b ON true WHERE t.name=$1 AND p.partition_index=$2 AND t.source_topic_id IS NOT NULL",
            &[&name, &partition],
        ).map_err(database_error)?.ok_or_else(|| invalid("unknown mirror partition"))?;
        let end: i64 = row.get(1);
        if let Some(base) = row.get::<_, Option<i64>>(2) {
            let count: i32 = row.get(3);
            if base.checked_add(i64::from(count)) != Some(end) {
                return Err(invalid("mirror tail disagrees with committed head"));
            }
            let epoch = row
                .get::<_, Option<i32>>(4)
                .ok_or_else(|| invalid("missing source leader epoch"))?;
            let digest = row
                .get::<_, &[u8]>(5)
                .try_into()
                .map_err(|_| invalid("invalid mirror digest"))?;
            return Ok(Some((base, epoch, digest)));
        }
        if row.get::<_, i64>(0) != end {
            return Err(invalid("missing mirror tail"));
        }
        Ok(None)
    }

    pub(in crate::diskless) fn publish_mirror(
        &self,
        client: &mut Client,
        name: &str,
        source_topic: Uuid,
        key: &str,
        partitions: &BTreeMap<i32, Vec<MirrorBatch>>,
    ) -> io::Result<()> {
        let mut tx = client.transaction().map_err(database_error)?;
        // Match the UUID lock order used by ordinary publication and forks.
        let indices: Vec<_> = partitions.keys().copied().collect();
        let rows = tx
            .query(
                "SELECT p.id,p.partition_index,p.next_offset FROM kafka_diskless.root_partitions p
             JOIN kafka_diskless.topics t ON t.id=p.topic_id
             WHERE t.name=$1 AND t.source_topic_id=$2 AND p.partition_index=ANY($3)
             ORDER BY p.id FOR UPDATE OF p",
                &[&name, &source_topic, &indices],
            )
            .map_err(database_error)?;
        if rows.len() != partitions.len() {
            return Err(invalid(
                "partition does not belong to the mirror source topic",
            ));
        }
        let mut touched = Vec::with_capacity(rows.len());
        for row in rows {
            let id = row.get(0);
            let index = row.get::<_, i32>(1);
            publish_partition(&mut tx, id, row.get(2), key, &partitions[&index])?;
            touched.push(id);
        }
        tx.commit().map_err(database_error)?;
        seal_committed_roots(client, &touched);
        Ok(())
    }
}

fn publish_partition(
    tx: &mut Transaction<'_>,
    id: Uuid,
    end: i64,
    key: &str,
    batches: &[MirrorBatch],
) -> io::Result<()> {
    let split = batches.partition_point(|batch| batch.base < end);
    let (prior, fresh) = batches.split_at(split);
    if let (Some(first), Some(last)) = (prior.first(), prior.last()) {
        let rows = tx
            .query(
                "SELECT base_offset,digest FROM kafka_diskless.batches
                 WHERE partition_id=$1 AND base_offset BETWEEN $2 AND $3 ORDER BY base_offset",
                &[&id, &first.base, &last.base],
            )
            .map_err(database_error)?;
        if last.next > end
            || rows.len() != prior.len()
            || rows.iter().zip(prior).any(|(row, batch)| {
                row.get::<_, i64>(0) != batch.base || row.get::<_, &[u8]>(1) != batch.digest
            })
        {
            return Err(invalid(
                "source batches conflict with previously mirrored offsets",
            ));
        }
    }
    let last = batches
        .last()
        .ok_or_else(|| invalid("missing mirror batches"))?;
    if let Some(first) = fresh.first() {
        if first.base != end {
            return Err(invalid(format!(
                "source offset gap: got {}, expected {}",
                first.base, end
            )));
        }
        // Every subrange and the new exclusive head commit together. A
        // retry that overlaps a prior pack publishes only its new suffix.
        let bases: Vec<_> = fresh.iter().map(|b| b.base).collect();
        let counts: Vec<_> = fresh.iter().map(|b| b.summary.count).collect();
        let digests: Vec<_> = fresh.iter().map(|b| b.digest.as_slice()).collect();
        let sizes: Vec<_> = fresh.iter().map(|b| b.size).collect();
        let offsets: Vec<_> = fresh.iter().map(|b| b.object_offset).collect();
        let timestamps: Vec<_> = fresh.iter().map(|b| b.summary.max_timestamp).collect();
        let epochs: Vec<_> = fresh.iter().map(|b| b.leader_epoch).collect();
        tx.execute(
                "INSERT INTO kafka_diskless.batches
                 (partition_id,object_key,base_offset,record_count,digest,size_bytes,object_offset,max_timestamp,source_leader_epoch)
                 SELECT $1,$2,b.* FROM unnest($3::bigint[], $4::integer[], $5::bytea[], $6::integer[],
                                              $7::bigint[], $8::bigint[], $9::integer[]) AS b",
                &[&id, &key, &bases, &counts, &digests, &sizes, &offsets, &timestamps, &epochs],
            ).map_err(database_error)?;
        tx.execute(
            "UPDATE kafka_diskless.root_partitions SET next_offset=$2 WHERE id=$1",
            &[&id, &last.next],
        )
        .map_err(database_error)?;
    }
    Ok(())
}
