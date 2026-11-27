use std::collections::BTreeMap;
use std::io;
use std::sync::{Mutex, MutexGuard};

use kafka_protocol::error::ResponseError;
use kafka_rust_core::branch::ROOT;
use kafka_rust_core::catalog_db::{
    config, connect, database_error, prepare_schema, recover_root_history, seal_root,
};
use postgres::types::ToSql;
use postgres::{Client, Config, GenericClient, Transaction};
use uuid::Uuid;

use crate::broker::{Topic, valid_name};

const STORAGE_ERROR: i16 = ResponseError::KafkaStorageError.code();
const UNKNOWN_PARTITION: i16 = ResponseError::UnknownTopicOrPartition.code();
const SEQUENCE_ERROR: i16 = ResponseError::OutOfOrderSequenceNumber.code();
const CLUSTER_ROW: &str =
    "SELECT version, cluster_id, store_identity FROM kafka_diskless.cluster WHERE singleton";

pub struct BatchRef {
    pub key: String,
    pub digest: [u8; 32],
    pub size: i32,
    pub count: i32,
    pub producer_id: i64,
    pub epoch: i16,
    pub sequence: i32,
}

pub struct Stored {
    pub base: i64,
    pub key: String,
    pub digest: [u8; 32],
    pub size: i32,
}

const ROOT_BATCHES: &str = "kafka_diskless.batches";
const CHILD_BATCHES: &str = "kafka_diskless.branch_batches";

#[derive(PartialEq, Eq)]
struct Child {
    name: String,
    cluster_id: Uuid,
    topics: BTreeMap<String, ChildTopic>,
}

#[derive(PartialEq, Eq)]
struct ChildTopic {
    id: Uuid,
    parent_topic_id: Uuid,
    fork_offset: i64,
}

impl Child {
    fn load(client: &mut impl GenericClient, name: &str) -> io::Result<Self> {
        let rows = client
            .query(
                "SELECT b.cluster_id, bt.topic_id, t.name, bt.parent_topic_id, bt.fork_offset
                 FROM kafka_diskless.branches b
                 JOIN kafka_diskless.branch_topics bt ON bt.cluster_id = b.cluster_id
                 JOIN kafka_diskless.topics t ON t.id = bt.parent_topic_id
                 WHERE b.name = $1",
                &[&name],
            )
            .map_err(database_error)?;
        let cluster_id = rows
            .first()
            .map(|row| row.get(0))
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown diskless branch"))?;
        Ok(Self {
            name: name.to_owned(),
            cluster_id,
            topics: rows
                .into_iter()
                .map(|row| {
                    (
                        row.get(2),
                        ChildTopic {
                            id: row.get(1),
                            parent_topic_id: row.get(3),
                            fork_offset: row.get(4),
                        },
                    )
                })
                .collect(),
        })
    }
}

struct Head<'a> {
    id: Uuid,
    end: i64,
    child_topic: Option<&'a ChildTopic>,
}

impl Head<'_> {
    // Each child topic has its own immutable parent prefix and local suffix.
    fn source_at(&self, offset: i64) -> (&'static str, Uuid, i64) {
        match self.child_topic {
            Some(topic) if offset < topic.fork_offset => {
                (ROOT_BATCHES, topic.parent_topic_id, topic.fork_offset)
            }
            Some(_) => (CHILD_BATCHES, self.id, self.end),
            None => (ROOT_BATCHES, self.id, self.end),
        }
    }
}

pub struct Catalog {
    pub cluster_id: String,
    root_id: String,
    child: Option<Child>,
    store_identity: String,
    config: Config,
    client: Mutex<Client>,
}

fn storage_error(err: postgres::Error) -> i16 {
    eprintln!("{}", database_error(err));
    STORAGE_ERROR
}

// Publication is already durable when this runs. Preserve its acknowledgement
// if timestamp sealing loses its connection; the pending xid is recoverable.
fn seal_committed_root(client: &mut Client, topic: Uuid) {
    if let Err(err) = seal_root(client, topic) {
        eprintln!(
            "diskless checkpoint sealing deferred: {}",
            database_error(err)
        );
    }
}

fn cluster_id(row: postgres::Row, store_identity: &str) -> io::Result<String> {
    if row.get::<_, i16>(0) != 1 {
        return Err(io::Error::other("unsupported diskless catalog version"));
    }
    if row.get::<_, &str>(2) != store_identity {
        return Err(io::Error::other(
            "diskless catalog uses a different object store",
        ));
    }
    Ok(row.get::<_, Uuid>(1).to_string())
}

impl Catalog {
    #[cfg(test)]
    pub fn open(url: &str, store_identity: &str) -> io::Result<Self> {
        Self::open_branch(url, store_identity, ROOT)
    }

    pub fn open_branch(url: &str, store_identity: &str, branch: &str) -> io::Result<Self> {
        let config = config(url)?;
        let mut client = connect(&config)?;
        let mut tx = client.transaction().map_err(database_error)?;
        prepare_schema(&mut tx)?;
        tx.execute(
            "INSERT INTO kafka_diskless.cluster (singleton, version, cluster_id, store_identity)
             VALUES (true, 1, $1, $2) ON CONFLICT (singleton) DO NOTHING",
            &[&Uuid::new_v4(), &store_identity],
        )
        .map_err(database_error)?;
        let root_id = cluster_id(
            tx.query_one(CLUSTER_ROW, &[]).map_err(database_error)?,
            store_identity,
        )?;
        let child = if branch == ROOT {
            None
        } else {
            Some(Child::load(&mut tx, branch)?)
        };
        tx.commit().map_err(database_error)?;
        recover_root_history(&mut client)?;
        Ok(Self {
            cluster_id: child
                .as_ref()
                .map_or_else(|| root_id.clone(), |b| b.cluster_id.to_string()),
            root_id,
            child,
            store_identity: store_identity.to_owned(),
            config,
            client: Mutex::new(client),
        })
    }

    fn connection(&self) -> Result<MutexGuard<'_, Client>, i16> {
        let mut client = self.client.lock().map_err(|_| STORAGE_ERROR)?;
        if client.is_closed() {
            let mut fresh = connect(&self.config).map_err(|_| STORAGE_ERROR)?;
            let row = fresh.query_one(CLUSTER_ROW, &[]).map_err(storage_error)?;
            if cluster_id(row, &self.store_identity).map_err(|_| STORAGE_ERROR)? != self.root_id {
                return Err(STORAGE_ERROR);
            }
            if let Some(child) = &self.child {
                let current = Child::load(&mut fresh, &child.name).map_err(|_| STORAGE_ERROR)?;
                if &current != child {
                    return Err(STORAGE_ERROR);
                }
            }
            *client = fresh;
        }
        Ok(client)
    }

    pub fn topics(&self) -> Result<Vec<Topic>, i16> {
        if let Some(child) = &self.child {
            return Ok(child
                .topics
                .iter()
                .map(|(name, topic)| Topic {
                    name: name.clone(),
                    id: topic.id,
                    partitions: 1,
                })
                .collect());
        }
        Ok(self
            .connection()?
            .query(
                "SELECT name, id FROM kafka_diskless.topics ORDER BY name",
                &[],
            )
            .map_err(storage_error)?
            .into_iter()
            .map(|row| Topic {
                name: row.get(0),
                id: row.get(1),
                partitions: 1,
            })
            .collect())
    }

    pub fn create(&self, name: &str, validate_only: bool) -> Result<Topic, i16> {
        if !valid_name(name) {
            return Err(ResponseError::InvalidTopicException.code());
        }
        if let Some(child) = &self.child {
            return Err(if child.topics.contains_key(name) {
                ResponseError::TopicAlreadyExists.code()
            } else {
                ResponseError::PolicyViolation.code()
            });
        }
        let topic = Topic {
            name: name.to_owned(),
            id: Uuid::new_v4(),
            partitions: 1,
        };
        let mut client = self.connection()?;
        let exists = if validate_only {
            client
                .query_opt(
                    "SELECT 1 FROM kafka_diskless.topics WHERE name = $1",
                    &[&name],
                )
                .map_err(storage_error)?
                .is_some()
        } else {
            client
                .execute(
                    "INSERT INTO kafka_diskless.topics (id, name) VALUES ($1, $2)
                 ON CONFLICT (name) DO NOTHING",
                    &[&topic.id, &name],
                )
                .map_err(storage_error)?
                == 0
        };
        if !validate_only && !exists {
            seal_committed_root(&mut client, topic.id);
        }
        if exists {
            Err(ResponseError::TopicAlreadyExists.code())
        } else {
            Ok(topic)
        }
    }

    pub fn init_producer(&self) -> Result<(i64, i16), i16> {
        let mut client = self.connection()?;
        let row = if let Some(child) = &self.child {
            client.query_one(
                "INSERT INTO kafka_diskless.branch_producers (cluster_id)
                 VALUES ($1) RETURNING id, epoch",
                &[&child.cluster_id],
            )
        } else {
            client.query_one(
                "INSERT INTO kafka_diskless.producers DEFAULT VALUES RETURNING id, epoch",
                &[],
            )
        };
        let row = row.map_err(storage_error)?;
        Ok((row.get(0), row.get(1)))
    }

    fn head(
        &self,
        client: &mut impl GenericClient,
        name: &str,
        lock: bool,
    ) -> Result<Head<'_>, i16> {
        let child_topic = self
            .child
            .as_ref()
            .map(|child| child.topics.get(name).ok_or(UNKNOWN_PARTITION))
            .transpose()?;
        let (query, key): (&str, &(dyn ToSql + Sync)) = match child_topic {
            Some(topic) => (
                "SELECT topic_id, next_offset FROM kafka_diskless.branch_topics WHERE topic_id = $1",
                &topic.id,
            ),
            None => (
                "SELECT id, next_offset FROM kafka_diskless.topics WHERE name = $1",
                &name,
            ),
        };
        let suffix = if lock { " FOR UPDATE" } else { "" };
        let row = client
            .query_opt(&format!("{query}{suffix}"), &[key])
            .map_err(storage_error)?
            .ok_or(UNKNOWN_PARTITION)?;
        Ok(Head {
            id: row.get(0),
            end: row.get(1),
            child_topic,
        })
    }

    fn batch_table(&self) -> &'static str {
        if self.child.is_some() {
            CHILD_BATCHES
        } else {
            ROOT_BATCHES
        }
    }

    pub fn publish(&self, name: &str, batch: &BatchRef) -> Result<i64, i16> {
        if batch.count <= 0 || batch.size <= 0 || batch.key.is_empty() {
            return Err(ResponseError::InvalidRecord.code());
        }
        let mut client = self.connection()?;
        let mut tx = client.transaction().map_err(storage_error)?;
        let Head { id, end: base, .. } = self.head(&mut tx, name, true)?;
        let producer = match batch.producer_id {
            -1 if batch.epoch == -1 && batch.sequence == -1 => None,
            0.. if batch.epoch >= 0 && batch.sequence >= 0 => {
                if let Some(previous) = self.previous_offset(&mut tx, id, batch)? {
                    tx.commit().map_err(storage_error)?;
                    if self.child.is_none() {
                        seal_committed_root(&mut client, id);
                    }
                    return Ok(previous);
                }
                Some(batch.producer_id)
            }
            _ => return Err(ResponseError::InvalidRecord.code()),
        };
        let end = base
            .checked_add(i64::from(batch.count))
            .ok_or(STORAGE_ERROR)?;
        tx.execute(
            &format!(
                "INSERT INTO {}
                (topic_id, base_offset, record_count, object_key, digest, size_bytes,
                 producer_id, producer_epoch, base_sequence)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                self.batch_table()
            ),
            &[
                &id,
                &base,
                &batch.count,
                &batch.key,
                &&batch.digest[..],
                &batch.size,
                &producer,
                &producer.map(|_| batch.epoch),
                &producer.map(|_| batch.sequence),
            ],
        )
        .map_err(storage_error)?;
        tx.execute(
            if self.child.is_some() {
                "UPDATE kafka_diskless.branch_topics SET next_offset = $2 WHERE topic_id = $1"
            } else {
                "UPDATE kafka_diskless.topics SET next_offset = $2 WHERE id = $1"
            },
            &[&id, &end],
        )
        .map_err(storage_error)?;
        tx.commit().map_err(storage_error)?;
        if self.child.is_none() {
            seal_committed_root(&mut client, id);
        }
        Ok(base)
    }

    pub fn end(&self, name: &str) -> Result<i64, i16> {
        Ok(self.head(&mut *self.connection()?, name, false)?.end)
    }

    pub fn refs(&self, name: &str, from: i64, max_bytes: usize) -> Result<(i64, Vec<Stored>), i16> {
        let mut client = self.connection()?;
        let head = self.head(&mut *client, name, false)?;
        let end = head.end;
        if !(0..=end).contains(&from) {
            return Err(ResponseError::OffsetOutOfRange.code());
        }
        let mut result = Vec::new();
        if from == end || max_bytes == 0 {
            return Ok((end, result));
        }
        // References never change. Pin the visible end before paging to exclude later commits.
        let (table, source, _) = head.source_at(from);
        let mut base: i64 = client
            .query_opt(
                &format!(
                    "SELECT base_offset FROM {table}
                     WHERE topic_id = $1 AND base_offset <= $2 ORDER BY base_offset DESC LIMIT 1"
                ),
                &[&source, &from],
            )
            .map_err(storage_error)?
            .ok_or(STORAGE_ERROR)?
            .get(0);
        let mut remaining = max_bytes;
        while base < end && remaining > 0 {
            let (table, source, limit) = head.source_at(base);
            let rows = client
                .query(
                    &format!(
                        "SELECT base_offset, record_count, object_key, digest, size_bytes
                         FROM {table} WHERE topic_id = $1 AND base_offset >= $2
                         AND base_offset < $3 ORDER BY base_offset LIMIT 64"
                    ),
                    &[&source, &base, &limit],
                )
                .map_err(storage_error)?;
            if rows.is_empty() {
                return Err(STORAGE_ERROR);
            }
            for row in rows {
                let size: i32 = row.get(4);
                if row.get::<_, i64>(0) != base {
                    return Err(STORAGE_ERROR);
                }
                if !result.is_empty() && size as usize > remaining {
                    return Ok((end, result));
                }
                result.push(Stored {
                    base,
                    key: row.get(2),
                    digest: row
                        .get::<_, &[u8]>(3)
                        .try_into()
                        .map_err(|_| STORAGE_ERROR)?,
                    size,
                });
                remaining = remaining.saturating_sub(size as usize);
                base = base
                    .checked_add(i64::from(row.get::<_, i32>(1)))
                    .filter(|next| *next <= limit)
                    .ok_or(STORAGE_ERROR)?;
            }
        }
        Ok((end, result))
    }

    // Called with the partition locked. The committed references double as the producer
    // state, so the high watermark and the retry answer always advance in the same commit.
    fn previous_offset(
        &self,
        tx: &mut Transaction<'_>,
        topic: Uuid,
        batch: &BatchRef,
    ) -> Result<Option<i64>, i16> {
        let producer = if let Some(child) = &self.child {
            tx.query_opt(
                "SELECT epoch FROM kafka_diskless.branch_producers
                 WHERE id = $1 AND cluster_id = $2 FOR SHARE",
                &[&batch.producer_id, &child.cluster_id],
            )
        } else {
            tx.query_opt(
                "SELECT epoch FROM kafka_diskless.producers WHERE id = $1 FOR SHARE",
                &[&batch.producer_id],
            )
        };
        let producer = producer
            .map_err(storage_error)?
            .ok_or(ResponseError::UnknownProducerId.code())?;
        if producer.get::<_, i16>(0) != batch.epoch {
            return Err(ResponseError::InvalidProducerEpoch.code());
        }
        let history = tx
            .query(
                &format!(
                    "SELECT base_sequence, record_count, digest, base_offset FROM {}
                     WHERE topic_id = $1 AND producer_id = $2 AND producer_epoch = $3
                     ORDER BY base_offset DESC LIMIT 5",
                    self.batch_table()
                ),
                &[&topic, &batch.producer_id, &batch.epoch],
            )
            .map_err(storage_error)?;
        let expected = history.first().map_or(0, |row| {
            // Kafka sequence numbers range from 0 through i32::MAX, inclusive.
            let sequence = row.get::<_, i32>(0) as u32;
            let count = row.get::<_, i32>(1) as u32;
            ((sequence + count) & i32::MAX as u32) as i32
        });
        if batch.sequence == expected {
            return Ok(None);
        }
        for row in history {
            if row.get::<_, i32>(0) == batch.sequence
                && row.get::<_, i32>(1) == batch.count
                && row.get::<_, &[u8]>(2) == batch.digest
            {
                return Ok(Some(row.get(3)));
            }
        }
        Err(SEQUENCE_ERROR)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_rust_core::branch::{create_branch, create_branch_at, create_branch_topics};
    use std::sync::Barrier;
    use std::thread;
    use std::time::{Duration, SystemTime};

    fn batch(producer_id: i64, sequence: i32, count: i32, digest: u8) -> BatchRef {
        BatchRef {
            key: Uuid::new_v4().to_string(),
            digest: [digest; 32],
            size: 100,
            count,
            producer_id,
            epoch: 0,
            sequence,
        }
    }

    #[test]
    #[ignore = "requires disposable PostgreSQL with track_commit_timestamp=on"]
    fn historical_fork_uses_commit_time_even_when_writer_was_already_publishing() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let root = Catalog::open(&url, "catalog-integration-test").unwrap();
        let name = Uuid::new_v4().to_string();
        let topic = root.create(&name, false).unwrap();
        let mut observer = connect(&config(&url).unwrap()).unwrap();
        let created: SystemTime = observer.query_one(
            "SELECT committed_at FROM kafka_diskless.root_checkpoints WHERE topic_id = $1 AND end_offset = 0",
            &[&topic.id],
        ).unwrap().get(0);
        let at = |time| create_branch_at(&url, &Uuid::new_v4().to_string(), ROOT, &name, time);
        assert_eq!(
            at(created - Duration::from_nanos(1)).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(at(created).unwrap().fork_offset, 0);
        assert_eq!(
            at(created + Duration::from_secs(86_400))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        let (pid, _) = root.init_producer().unwrap();
        let batch = batch(pid, 0, 3, 70);
        assert_eq!(root.publish(&name, &batch), Ok(0));
        assert_eq!(root.publish(&name, &batch), Ok(0));
        let first_commit: SystemTime = observer.query_one(
            "SELECT pg_xact_commit_timestamp(xmin) FROM kafka_diskless.batches WHERE topic_id = $1",
            &[&topic.id],
        ).unwrap().get(0);
        assert_eq!(at(first_commit).unwrap().fork_offset, 3);

        // Stage two manifests in one publication transaction. Their stamps
        // are equal, and the fork must include either both or neither.
        let mut publication = observer.transaction().unwrap();
        for (base, count) in [(3i64, 4i32), (7, 2)] {
            publication.execute(
                "INSERT INTO kafka_diskless.batches (topic_id, base_offset, record_count, object_key, digest, size_bytes)
                 VALUES ($1, $2, $3, 'staged', $4, 100)", &[&topic.id, &base, &count, &&[71u8; 32][..]],
            ).unwrap();
            publication
                .execute(
                    "UPDATE kafka_diskless.topics SET next_offset = $2 WHERE id = $1",
                    &[&topic.id, &(base + i64::from(count))],
                )
                .unwrap();
        }
        let cutoff = publication
            .query_one("SELECT clock_timestamp(), pg_backend_pid()", &[])
            .unwrap();
        let point: SystemTime = cutoff.get(0);
        thread::scope(|scope| {
            let fork = scope.spawn(|| at(point));
            wait_for_waiter(&mut publication, cutoff.get(1));
            publication.commit().unwrap();
            assert_eq!(fork.join().unwrap().unwrap().fork_offset, 3);
        });
        let second_commit: SystemTime = observer.query_one(
            "SELECT pg_xact_commit_timestamp(xmin) FROM kafka_diskless.batches WHERE topic_id = $1 AND base_offset = 3",
            &[&topic.id],
        ).unwrap().get(0);
        assert!(second_commit > point);
        assert_eq!(
            at(second_commit - Duration::from_nanos(1))
                .unwrap()
                .fork_offset,
            3
        );
        assert_eq!(at(second_commit).unwrap().fork_offset, 9);
        let mut aborted = observer.transaction().unwrap();
        aborted
            .execute(
                "UPDATE kafka_diskless.topics SET next_offset = 100 WHERE id = $1",
                &[&topic.id],
            )
            .unwrap();
        aborted.rollback().unwrap();
        let rows = observer.query(
            "SELECT end_offset, committed_at FROM kafka_diskless.root_checkpoints WHERE topic_id = $1 ORDER BY end_offset",
            &[&topic.id],
        ).unwrap();
        let history: Vec<(i64, SystemTime)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
        assert_eq!(
            history,
            [
                (0, created),
                (3, first_commit),
                (7, second_commit),
                (9, second_commit)
            ]
        );
    }

    #[test]
    #[ignore = "requires disposable PostgreSQL with track_commit_timestamp=on"]
    fn gaps_require_a_new_floor_and_clock_regressions_fail_closed() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let store = "catalog-integration-test";
        let root = Catalog::open(&url, store).unwrap();
        let name = Uuid::new_v4().to_string();
        let topic = root.create(&name, false).unwrap();
        let (pid, _) = root.init_producer().unwrap();
        let item = batch(pid, 0, 2, 8);
        assert_eq!(root.publish(&name, &item), Ok(0));
        let mut observer = connect(&config(&url).unwrap()).unwrap();
        let now = |c: &mut Client| {
            c.query_one("SELECT clock_timestamp()", &[])
                .unwrap()
                .get::<_, SystemTime>(0)
        };
        let before_gap = now(&mut observer);
        // Simulate a crash followed by xid reuse. A 32-bit cast alone would
        // now resolve to an unrelated transaction with the same low bits.
        observer
            .execute(
                "UPDATE kafka_diskless.root_checkpoints SET publication_xid =
             ((pg_current_xact_id()::text::numeric + 4294967296)::text)::xid8, committed_at = NULL
             WHERE topic_id = $1 AND end_offset = 2",
                &[&topic.id],
            )
            .unwrap();
        let at = |time| create_branch_at(&url, &Uuid::new_v4().to_string(), ROOT, &name, time);
        assert_eq!(
            at(before_gap).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let recovered = Catalog::open(&url, store).unwrap();
        assert_eq!(
            at(before_gap).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(at(now(&mut observer)).unwrap().fork_offset, 2);
        assert_eq!(recovered.publish(&name, &item), Ok(0));
        observer.execute(
            "UPDATE kafka_diskless.root_checkpoints SET committed_at = clock_timestamp() + interval '1 day'
             WHERE topic_id = $1 AND end_offset = 2", &[&topic.id],
        ).unwrap();
        assert_eq!(recovered.publish(&name, &batch(pid, 2, 1, 9)), Ok(2));
        assert_eq!(
            at(now(&mut observer)).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            create_branch(&url, &Uuid::new_v4().to_string(), ROOT, &name)
                .unwrap()
                .fork_offset,
            3
        );
    }

    fn wait_for_waiter(tx: &mut Transaction<'_>, blocker: i32) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let waiting: bool = tx
                .query_one(
                    "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted
                     AND $1 = ANY(pg_blocking_pids(pid)))",
                    &[&blocker],
                )
                .unwrap()
                .get(0);
            if waiting {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no session waiting on {blocker}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    #[ignore = "set KAFKA_DISKLESS_TEST_DATABASE_URL to a disposable PostgreSQL database"]
    fn fork_waits_for_an_inflight_multi_record_append() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let store = "catalog-integration-test";
        let writer = Catalog::open(&url, store).unwrap();
        let name = Uuid::new_v4().to_string();
        let branch = Uuid::new_v4().to_string();
        let empty_branch = Uuid::new_v4().to_string();
        writer.create(&name, false).unwrap();
        assert_eq!(
            create_branch(&url, &empty_branch, ROOT, &name)
                .unwrap()
                .fork_offset,
            0
        );
        let (producer, _) = writer.init_producer().unwrap();
        let mut lock_client = connect(&config(&url).unwrap()).unwrap();
        let writer_pid: i32 = writer
            .connection()
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0);
        thread::scope(|scope| {
            // Hold the producer lock to stop publish after it has locked the partition.
            let mut lock = lock_client.transaction().unwrap();
            let blocker: i32 = lock.query_one(
                "SELECT pg_backend_pid() FROM kafka_diskless.producers WHERE id = $1 FOR UPDATE",
                &[&producer],
            ).unwrap().get(0);
            let append = scope.spawn(|| writer.publish(&name, &batch(producer, 0, 42, 7)));
            wait_for_waiter(&mut lock, blocker);
            let fork = scope.spawn(|| create_branch(&url, &branch, ROOT, &name));
            wait_for_waiter(&mut lock, writer_pid);
            lock.commit().unwrap();

            assert_eq!(append.join().unwrap(), Ok(0));
            assert_eq!(fork.join().unwrap().unwrap().fork_offset, 42);
        });
        let child = Catalog::open_branch(&url, store, &branch).unwrap();
        let (end, refs) = child.refs(&name, 41, 1).unwrap();
        assert_eq!((end, refs.len(), refs[0].base), (42, 1, 0));
        let empty = Catalog::open_branch(&url, store, &empty_branch).unwrap();
        assert!(empty.refs(&name, 0, 1).unwrap().1.is_empty());
        let (empty_pid, _) = empty.init_producer().unwrap();
        assert_eq!(empty.publish(&name, &batch(empty_pid, 0, 1, 9)), Ok(0));
        assert_eq!(
            child.publish(&name, &batch(empty_pid, 0, 1, 9)),
            Err(ResponseError::UnknownProducerId.code())
        );
    }

    #[test]
    #[ignore = "set KAFKA_DISKLESS_TEST_DATABASE_URL to a disposable PostgreSQL database"]
    fn fork_shares_exactly_its_committed_prefix() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let store = "catalog-integration-test";
        let open = |branch: &str| Catalog::open_branch(&url, store, branch).unwrap();
        let root = open(ROOT);
        let name = Uuid::new_v4().to_string();
        let branch = Uuid::new_v4().to_string();
        let root_topic = root.create(&name, false).unwrap();
        let (root_pid, _) = root.init_producer().unwrap();
        assert_eq!(root.publish(&name, &batch(root_pid, 0, 3, 1)), Ok(0));

        assert!(Catalog::open_branch(&url, store, &branch).is_err());
        assert_eq!(
            create_branch(&url, &branch, ROOT, &name)
                .unwrap()
                .fork_offset,
            3
        );
        assert_eq!(
            create_branch(&url, &branch, ROOT, &name)
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            create_branch(&url, "nested", &branch, &name)
                .unwrap_err()
                .kind(),
            io::ErrorKind::Unsupported
        );
        assert_eq!(
            create_branch(&url, &branch, ROOT, "unknown/root/topic")
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );

        let child = open(&branch);
        let topics = child.topics().unwrap();
        assert_eq!(topics.len(), 1);
        assert_eq!(topics[0].name, name);
        assert_ne!(topics[0].id, root_topic.id);
        let child_topic = topics[0].id;
        let child_cluster = child.cluster_id.clone();
        assert_ne!(child_cluster, root.cluster_id);
        assert_eq!(
            child.create(&name, false).unwrap_err(),
            ResponseError::TopicAlreadyExists.code()
        );
        assert_eq!(
            child.create("other-topic", true).unwrap_err(),
            ResponseError::PolicyViolation.code()
        );
        let copied: i64 = child
            .connection()
            .unwrap()
            .query_one(
                "SELECT count(*) FROM kafka_diskless.branch_batches WHERE topic_id = $1",
                &[&child_topic],
            )
            .unwrap()
            .get(0);
        assert_eq!(copied, 0);
        assert_eq!(root.publish(&name, &batch(root_pid, 3, 3, 2)), Ok(3));
        assert_eq!(child.end(&name), Ok(3));
        let (child_pid, _) = child.init_producer().unwrap();
        assert_eq!(
            child.publish(&name, &batch(root_pid, 0, 1, 3)),
            Err(ResponseError::UnknownProducerId.code())
        );
        assert_eq!(
            root.publish(&name, &batch(child_pid, 0, 1, 4)),
            Err(ResponseError::UnknownProducerId.code())
        );
        assert_eq!(child.publish(&name, &batch(child_pid, 0, 2, 5)), Ok(3));
        drop(child);

        let reopened = open(&branch);
        assert_eq!(reopened.cluster_id, child_cluster);
        assert_eq!(reopened.topics().unwrap()[0].id, child_topic);
        assert_eq!(reopened.publish(&name, &batch(child_pid, 0, 2, 5)), Ok(3));
        let (end, rows) = reopened.refs(&name, 1, 200).unwrap();
        assert_eq!(end, 5);
        assert_eq!(
            rows.iter()
                .map(|r| (r.base, r.digest[0]))
                .collect::<Vec<_>>(),
            [(0, 1), (3, 5)]
        );
        assert_eq!(reopened.refs(&name, 3, 1).unwrap().1[0].digest, [5; 32]);
        assert_eq!(reopened.refs(&name, 0, 150).unwrap().1.len(), 1);
        assert_eq!(root.refs(&name, 3, 1).unwrap().1[0].digest, [2; 32]);
    }

    #[test]
    #[ignore = "set KAFKA_DISKLESS_TEST_DATABASE_URL to a disposable PostgreSQL database"]
    fn branch_topics_have_independent_prefixes_and_producer_sequences() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let store = "catalog-integration-test";
        let root = Catalog::open(&url, store).unwrap();
        let orders = Uuid::new_v4().to_string();
        let payments = Uuid::new_v4().to_string();
        let excluded = Uuid::new_v4().to_string();
        let branch = Uuid::new_v4().to_string();
        let root_orders = root.create(&orders, false).unwrap();
        let root_payments = root.create(&payments, false).unwrap();
        root.create(&excluded, false).unwrap();

        let (root_pid, _) = root.init_producer().unwrap();
        assert_eq!(root.publish(&orders, &batch(root_pid, 0, 2, 1)), Ok(0));
        assert_eq!(root.publish(&payments, &batch(root_pid, 0, 4, 2)), Ok(0));
        assert_eq!(
            create_branch_topics(&url, &branch, ROOT, &[&orders, &payments], None).unwrap(),
            [(orders.clone(), 2), (payments.clone(), 4)]
        );

        let child = Catalog::open_branch(&url, store, &branch).unwrap();
        let topics = || {
            child
                .topics()
                .unwrap()
                .into_iter()
                .map(|topic| (topic.name, topic.id))
                .collect::<BTreeMap<_, _>>()
        };
        let child_topics = topics();
        assert_eq!(child_topics.len(), 2);
        assert_ne!(child_topics[&orders], child_topics[&payments]);
        assert_ne!(child_topics[&orders], root_orders.id);
        assert_ne!(child_topics[&payments], root_payments.id);
        assert_ne!(child.cluster_id, root.cluster_id);
        assert_eq!(child.end(&excluded), Err(UNKNOWN_PARTITION));
        assert_eq!(child.refs(&excluded, 0, 100).err(), Some(UNKNOWN_PARTITION));

        assert_eq!(root.publish(&orders, &batch(root_pid, 2, 1, 3)), Ok(2));
        assert_eq!(root.publish(&payments, &batch(root_pid, 4, 1, 4)), Ok(4));
        assert_eq!(child.end(&orders), Ok(2));
        assert_eq!(child.end(&payments), Ok(4));

        let (child_pid, _) = child.init_producer().unwrap();
        let orders_batch = batch(child_pid, 0, 3, 5);
        let payments_batch = batch(child_pid, 0, 2, 6);
        assert_eq!(child.publish(&orders, &orders_batch), Ok(2));
        assert_eq!(child.publish(&payments, &payments_batch), Ok(4));
        assert_eq!(
            child.publish(&excluded, &orders_batch),
            Err(UNKNOWN_PARTITION)
        );
        reconnect(&child, &root);
        assert_eq!(topics(), child_topics);
        assert_eq!(child.publish(&orders, &orders_batch), Ok(2));
        assert_eq!(child.publish(&payments, &payments_batch), Ok(4));

        let read = |catalog: &Catalog, name, from| {
            let (end, rows) = catalog.refs(name, from, 200).unwrap();
            let offsets = rows
                .iter()
                .map(|r| (r.base, r.digest[0]))
                .collect::<Vec<_>>();
            (end, offsets)
        };
        assert_eq!(read(&child, &orders, 1), (5, vec![(0, 1), (2, 5)]));
        assert_eq!(read(&child, &payments, 3), (6, vec![(0, 2), (4, 6)]));
        assert_eq!(read(&root, &orders, 2), (3, vec![(2, 3)]));
        assert_eq!(read(&root, &payments, 4), (5, vec![(4, 4)]));
    }

    #[test]
    #[ignore = "set KAFKA_DISKLESS_TEST_DATABASE_URL to a disposable PostgreSQL database"]
    fn concurrent_publication_and_persistent_producer_state() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let open = || Catalog::open(&url, "catalog-integration-test").unwrap();
        let first = open();
        let second = open();
        let name = Uuid::new_v4().to_string();
        first.create(&name, true).unwrap();
        assert_eq!(first.end(&name), Err(UNKNOWN_PARTITION));
        let topic = first.create(&name, false).unwrap();
        assert_eq!(second.create(&name, false).unwrap_err(), 36);
        assert_eq!(second.cluster_id, first.cluster_id);
        assert!(Catalog::open(&url, "different-store").is_err());

        let (pid, epoch) = first.init_producer().unwrap();
        assert_eq!(epoch, 0);
        let barrier = Barrier::new(2);
        let race = |catalog: &Catalog| {
            let retry = batch(pid, 0, 3, 42);
            barrier.wait();
            catalog.publish(&name, &retry)
        };
        thread::scope(|scope| {
            let left = scope.spawn(|| race(&first));
            let right = scope.spawn(|| race(&second));
            assert_eq!(left.join().unwrap(), Ok(0));
            assert_eq!(right.join().unwrap(), Ok(0));
        });

        let (end, refs) = second.refs(&name, 1, 1).unwrap();
        assert_eq!((end, refs.len(), refs[0].base), (3, 1, 0));
        assert_eq!(refs[0].digest, [42; 32]);
        assert_eq!(
            second.publish(&name, &batch(pid, 0, 3, 43)),
            Err(SEQUENCE_ERROR)
        );
        assert_eq!(
            second.publish(&name, &batch(pid, 0, 2, 42)),
            Err(SEQUENCE_ERROR)
        );
        assert_eq!(
            second.publish(&name, &batch(pid, 4, 1, 44)),
            Err(SEQUENCE_ERROR)
        );
        assert_eq!(second.publish(&name, &batch(i64::MAX, 0, 3, 0)), Err(59));
        let mut fenced = batch(pid, 3, 1, 0);
        fenced.epoch = 1;
        assert_eq!(second.publish(&name, &fenced), Err(47));
        assert_eq!(second.end(&name), Ok(3));

        drop(second);
        let recovered = open();
        assert!(
            recovered
                .topics()
                .unwrap()
                .iter()
                .any(|t| t.name == name && t.id == topic.id)
        );
        assert_eq!(recovered.publish(&name, &batch(pid, 0, 3, 42)), Ok(0));
        for sequence in 3..8 {
            assert_eq!(
                recovered.publish(&name, &batch(pid, sequence, 1, 44)),
                Ok(i64::from(sequence))
            );
        }
        assert_eq!(
            recovered.publish(&name, &batch(pid, 0, 3, 42)),
            Err(SEQUENCE_ERROR)
        );
        assert_eq!(recovered.publish(&name, &batch(pid, 3, 1, 44)), Ok(3));
        assert_eq!(recovered.end(&name), Ok(8));

        let (next_pid, _) = recovered.init_producer().unwrap();
        assert_ne!(pid, next_pid);
        // Large synthetic counts exercise sequence rollover without allocating record payloads.
        assert_eq!(
            first.publish(&name, &batch(next_pid, 0, i32::MAX, 50)),
            Ok(8)
        );
        assert_eq!(
            first.publish(&name, &batch(next_pid, i32::MAX, 2, 51)),
            Ok(8 + i64::from(i32::MAX))
        );
        assert_eq!(
            first.publish(&name, &batch(next_pid, 1, 1, 52)),
            Ok(10 + i64::from(i32::MAX))
        );

        let mut ordinary = batch(-1, -1, 1, 53);
        ordinary.epoch = -1;
        let last = 11 + i64::from(i32::MAX);
        assert_eq!(first.publish(&name, &ordinary), Ok(last));
        assert_eq!(first.publish(&name, &ordinary), Ok(last + 1));
        assert_eq!(first.refs(&name, last, 100).unwrap().1.len(), 1);
        assert_eq!(first.refs(&name, last + 2, 100).unwrap().1.len(), 0);
        assert_eq!(first.refs(&name, last + 3, 100).err(), Some(1));

        for offset in last + 2..last + 66 {
            assert_eq!(first.publish(&name, &ordinary), Ok(offset));
        }
        let (end, page) = first.refs(&name, last, 6550).unwrap();
        assert_eq!((end, page.len(), page[64].base), (last + 66, 65, last + 64));

        // Lose the database connection between requests. An in-flight request may fail
        // once, but subsequent requests must reconnect to the same durable catalog.
        reconnect(&first, &recovered);
        assert_eq!(first.end(&name), Ok(end));
    }

    fn reconnect(catalog: &Catalog, observer: &Catalog) {
        let backend: i32 = catalog
            .connection()
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0);
        let killed: bool = observer
            .connection()
            .unwrap()
            .query_one("SELECT pg_terminate_backend($1)", &[&backend])
            .unwrap()
            .get(0);
        assert!(killed);
        for _ in 0..10 {
            thread::sleep(Duration::from_millis(25));
            let mut handle = catalog.connection().unwrap();
            if let Ok(row) = handle.query_one("SELECT pg_backend_pid()", &[])
                && row.get::<_, i32>(0) != backend
            {
                break;
            }
        }
        let connected: i32 = catalog
            .connection()
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0);
        assert_ne!(connected, backend);
    }
}
