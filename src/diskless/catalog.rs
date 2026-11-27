use std::io;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use kafka_protocol::error::ResponseError;
use postgres::{Client, Config, NoTls, Transaction};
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

pub struct Catalog {
    pub cluster_id: String,
    store_identity: String,
    config: Config,
    client: Mutex<Client>,
}

// PostgreSQL error details (including a DSN or query parameters) can contain secrets.
fn database_error(err: postgres::Error) -> io::Error {
    let code = err.code().map_or("unavailable", |state| state.code());
    io::Error::other(format!("diskless PostgreSQL error ({code})"))
}

fn storage_error(err: postgres::Error) -> i16 {
    eprintln!("{}", database_error(err));
    STORAGE_ERROR
}

fn connect(config: &Config) -> io::Result<Client> {
    let mut client = config.connect(NoTls).map_err(database_error)?;
    client
        .batch_execute(
            "SET search_path TO pg_catalog;
             SET synchronous_commit TO on;
             SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED",
        )
        .map_err(database_error)?;
    Ok(client)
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
    pub fn open(url: &str, store_identity: &str) -> io::Result<Self> {
        let mut config: Config = url.parse().map_err(database_error)?;
        config.connect_timeout(Duration::from_secs(5));
        let mut client = connect(&config)?;
        let mut tx = client.transaction().map_err(database_error)?;
        // Concurrent first boots must agree on the same schema, cluster ID and object store.
        tx.batch_execute("SELECT pg_advisory_xact_lock(1801545313, 1)")
            .map_err(database_error)?;
        tx.batch_execute(include_str!("schema.sql"))
            .map_err(database_error)?;
        tx.execute(
            "INSERT INTO kafka_diskless.cluster (singleton, version, cluster_id, store_identity)
             VALUES (true, 1, $1, $2) ON CONFLICT (singleton) DO NOTHING",
            &[&Uuid::new_v4(), &store_identity],
        )
        .map_err(database_error)?;
        let id = cluster_id(
            tx.query_one(CLUSTER_ROW, &[]).map_err(database_error)?,
            store_identity,
        )?;
        tx.commit().map_err(database_error)?;
        Ok(Self {
            cluster_id: id,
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
            if cluster_id(row, &self.store_identity).map_err(|_| STORAGE_ERROR)? != self.cluster_id
            {
                return Err(STORAGE_ERROR);
            }
            *client = fresh;
        }
        Ok(client)
    }

    pub fn topics(&self) -> Result<Vec<Topic>, i16> {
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
        if exists {
            Err(ResponseError::TopicAlreadyExists.code())
        } else {
            Ok(topic)
        }
    }

    pub fn init_producer(&self) -> Result<(i64, i16), i16> {
        let row = self
            .connection()?
            .query_one(
                "INSERT INTO kafka_diskless.producers DEFAULT VALUES RETURNING id, epoch",
                &[],
            )
            .map_err(storage_error)?;
        Ok((row.get(0), row.get(1)))
    }

    pub fn publish(&self, name: &str, batch: &BatchRef) -> Result<i64, i16> {
        if batch.count <= 0 || batch.size <= 0 || batch.key.is_empty() {
            return Err(ResponseError::InvalidRecord.code());
        }
        let mut client = self.connection()?;
        let mut tx = client.transaction().map_err(storage_error)?;
        let row = tx
            .query_opt(
                "SELECT id, next_offset FROM kafka_diskless.topics WHERE name = $1 FOR UPDATE",
                &[&name],
            )
            .map_err(storage_error)?
            .ok_or(UNKNOWN_PARTITION)?;
        let id: Uuid = row.get(0);
        let base: i64 = row.get(1);
        let producer = match batch.producer_id {
            -1 if batch.epoch == -1 && batch.sequence == -1 => None,
            0.. if batch.epoch >= 0 && batch.sequence >= 0 => {
                if let Some(previous) = previous_offset(&mut tx, id, batch)? {
                    tx.commit().map_err(storage_error)?;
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
            "INSERT INTO kafka_diskless.batches
                (topic_id, base_offset, record_count, object_key, digest, size_bytes,
                 producer_id, producer_epoch, base_sequence)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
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
            "UPDATE kafka_diskless.topics SET next_offset = $2 WHERE id = $1",
            &[&id, &end],
        )
        .map_err(storage_error)?;
        tx.commit().map_err(storage_error)?;
        Ok(base)
    }

    pub fn end(&self, name: &str) -> Result<i64, i16> {
        Ok(self
            .connection()?
            .query_opt(
                "SELECT next_offset FROM kafka_diskless.topics WHERE name = $1",
                &[&name],
            )
            .map_err(storage_error)?
            .ok_or(UNKNOWN_PARTITION)?
            .get(0))
    }

    pub fn refs(&self, name: &str, from: i64, max_bytes: usize) -> Result<(i64, Vec<Stored>), i16> {
        let mut client = self.connection()?;
        let topic = client
            .query_opt(
                "SELECT id, next_offset FROM kafka_diskless.topics WHERE name = $1",
                &[&name],
            )
            .map_err(storage_error)?
            .ok_or(UNKNOWN_PARTITION)?;
        let id: Uuid = topic.get(0);
        let end: i64 = topic.get(1);
        if !(0..=end).contains(&from) {
            return Err(ResponseError::OffsetOutOfRange.code());
        }
        let mut result = Vec::new();
        if from == end || max_bytes == 0 {
            return Ok((end, result));
        }
        // References never change. Pin the visible end before paging to exclude later commits.
        let mut base: i64 = client
            .query_opt(
                "SELECT base_offset FROM kafka_diskless.batches
             WHERE topic_id = $1 AND base_offset <= $2 ORDER BY base_offset DESC LIMIT 1",
                &[&id, &from],
            )
            .map_err(storage_error)?
            .ok_or(STORAGE_ERROR)?
            .get(0);
        let mut remaining = max_bytes;
        while base < end && remaining > 0 {
            let rows = client
                .query(
                    "SELECT base_offset, record_count, object_key, digest, size_bytes
                 FROM kafka_diskless.batches WHERE topic_id = $1 AND base_offset >= $2
                 AND base_offset < $3 ORDER BY base_offset LIMIT 64",
                    &[&id, &base, &end],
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
                    .ok_or(STORAGE_ERROR)?;
            }
        }
        Ok((end, result))
    }
}

// Called with the partition locked. The committed references double as the producer
// state, so the high watermark and the retry answer always advance in the same commit.
fn previous_offset(
    tx: &mut Transaction<'_>,
    topic: Uuid,
    batch: &BatchRef,
) -> Result<Option<i64>, i16> {
    let producer = tx
        .query_opt(
            "SELECT epoch FROM kafka_diskless.producers WHERE id = $1 FOR SHARE",
            &[&batch.producer_id],
        )
        .map_err(storage_error)?
        .ok_or(ResponseError::UnknownProducerId.code())?;
    if producer.get::<_, i16>(0) != batch.epoch {
        return Err(ResponseError::InvalidProducerEpoch.code());
    }
    let history = tx
        .query(
            "SELECT base_sequence, record_count, digest, base_offset FROM kafka_diskless.batches
         WHERE topic_id = $1 AND producer_id = $2 AND producer_epoch = $3
         ORDER BY base_offset DESC LIMIT 5",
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::thread;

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
        let backend: i32 = first
            .connection()
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0);
        let killed: bool = recovered
            .connection()
            .unwrap()
            .query_one("SELECT pg_terminate_backend($1)", &[&backend])
            .unwrap()
            .get(0);
        assert!(killed);
        for _ in 0..10 {
            thread::sleep(Duration::from_millis(25));
            let mut handle = first.connection().unwrap();
            if let Ok(row) = handle.query_one("SELECT pg_backend_pid()", &[])
                && row.get::<_, i32>(0) != backend
            {
                break;
            }
        }
        let connected: i32 = first
            .connection()
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0);
        assert_ne!(connected, backend);
        assert_eq!(first.end(&name), Ok(end));
    }
}
