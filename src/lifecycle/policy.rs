//! Periodic, partition-local retention over a topic's visible manifest ranges.
use super::{ROOT, catalog, collect_objects, database_error, missing, object_store};
use postgres::Client;
use std::{io, thread, time::Duration};
use uuid::Uuid;

struct Partition {
    id: Uuid,
    parent: Uuid,
    fork: Option<i64>,
}

pub struct RetentionPolicy {
    pub age_ms: Option<i64>,
    pub bytes: Option<i64>,
    pub interval_seconds: u64,
    pub gc_grace_seconds: u32,
}

impl RetentionPolicy {
    pub fn run(&self, url: &str, branch: &str, topic: &str) -> io::Result<()> {
        if self.age_ms.is_none() && self.bytes.is_none()
            || self.age_ms.is_some_and(|v| v < 0)
            || self.bytes.is_some_and(|v| v < 0)
            || self.interval_seconds == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "supply a nonnegative retention limit and a positive interval",
            ));
        }
        let mut client = catalog(url)?;
        // Validate the paired payload store before advancing any logical offsets.
        object_store(&mut client)?;
        let rows = if branch == ROOT {
            client.query(
                "SELECT p.id, p.id, NULL::bigint FROM kafka_diskless.root_partitions p
                 JOIN kafka_diskless.topics t ON p.topic_id=t.id WHERE t.name=$1 ORDER BY p.partition_index",
                &[&topic],
            )
        } else {
            client.query(
                "SELECT p.id,p.parent_partition_id,p.fork_offset FROM kafka_diskless.branch_partitions p
                 JOIN kafka_diskless.branch_topics bt ON bt.topic_id=p.topic_id
                 JOIN kafka_diskless.branches b ON b.cluster_id=bt.cluster_id
                 JOIN kafka_diskless.topics t ON t.id=bt.parent_topic_id
                 WHERE b.name=$1 AND t.name=$2 ORDER BY p.partition_index",
                &[&branch, &topic],
            )
        }.map_err(database_error)?;
        if rows.is_empty() {
            return Err(missing("branch topic"));
        }
        // Pin identities for the process lifetime. A recreated branch requires a fresh policy worker.
        let partitions: Vec<_> = rows
            .into_iter()
            .map(|row| Partition {
                id: row.get(0),
                parent: row.get(1),
                fork: row.get(2),
            })
            .collect();
        loop {
            let mut changed = 0;
            for partition in &partitions {
                changed += self.apply(&mut client, partition)?;
            }
            let deleted = collect_objects(url, self.gc_grace_seconds)?;
            println!(
                "Maintenance '{branch}/{topic}': advanced {changed} partitions, collected {deleted} objects"
            );
            thread::sleep(Duration::from_secs(self.interval_seconds));
        }
    }

    fn apply(&self, client: &mut Client, partition: &Partition) -> io::Result<u64> {
        let table = if partition.fork.is_some() {
            "branch_partitions"
        } else {
            "root_partitions"
        };
        let row = client
            .query_opt(
                &format!("SELECT start_offset,next_offset FROM kafka_diskless.{table} WHERE id=$1"),
                &[&partition.id],
            )
            .map_err(database_error)?
            .ok_or_else(|| missing("policy partition"))?;
        let start: i64 = row.get(0);
        let end: i64 = row.get(1);
        if start == end {
            return Ok(0);
        }
        // Use the captured end, so appends after the snapshot can never be removed by this sweep.
        // A fresh (or unindexed legacy) batch stops the age-based prefix immediately.
        let cut: i64 = client.query_one(
            "WITH visible AS (
                SELECT base_offset,record_count,max_timestamp,size_bytes FROM kafka_diskless.batches
                WHERE partition_id=$1 AND base_offset >= $3 AND base_offset < coalesce($5::bigint,$4::bigint)
                UNION ALL
                SELECT base_offset,record_count,max_timestamp,size_bytes FROM kafka_diskless.branch_batches
                WHERE partition_id=$2 AND base_offset >= greatest($5::bigint,$3::bigint) AND base_offset < $4 AND $5 IS NOT NULL
             ), sizes AS (
                SELECT *,sum(size_bytes) OVER (ORDER BY base_offset DESC ROWS UNBOUNDED PRECEDING) AS suffix_bytes
                FROM visible
             ) SELECT greatest(
                coalesce(min(base_offset) FILTER (WHERE $6::bigint IS NULL OR max_timestamp IS NULL OR
                    max_timestamp >= floor(extract(epoch FROM statement_timestamp())*1000)::bigint - $6), $4),
                coalesce(max(base_offset+record_count) FILTER (WHERE suffix_bytes > $7::bigint), $3)
             ) FROM sizes",
            &[&partition.parent, &partition.id, &start, &end, &partition.fork, &self.age_ms, &self.bytes],
        ).map_err(database_error)?.get(0);
        if cut == start {
            return Ok(0);
        }
        client.execute(&format!(
            "UPDATE kafka_diskless.{table} SET start_offset=$2 WHERE id=$1 AND start_offset < $2"
        ), &[&partition.id, &cut]).map_err(database_error)
    }
}
