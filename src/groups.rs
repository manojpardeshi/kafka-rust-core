//! Durable coordinator state for one group on one diskless branch.
pub(crate) mod classic;
pub(crate) mod modern;

use crate::Broker;
use kafka_protocol::error::ResponseError as E;
use postgres::Transaction;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct GroupState {
    pub classic: classic::ClassicState,
    pub modern: modern::ModernState,
}

impl GroupState {
    pub fn allow_classic(&mut self, now: i64) -> Result<(), i16> {
        if self.modern.active(now) {
            return Err(E::InconsistentGroupProtocol.code());
        }
        Ok(())
    }
}

fn db_error(e: postgres::Error) -> i16 {
    eprintln!("{}", kafka_rust_core::catalog_db::database_error(e));
    E::CoordinatorNotAvailable.code()
}

fn cluster(broker: &Broker) -> Result<Uuid, i16> {
    broker
        .cluster_id
        .parse()
        .map_err(|_| E::CoordinatorNotAvailable.code())
}

pub(crate) fn with_state<T>(
    broker: &Broker,
    group: &str,
    f: impl FnOnce(&mut Transaction<'_>, &mut GroupState, i64) -> Result<T, i16>,
) -> Result<T, i16> {
    if group.is_empty() || group.contains('\0') || group.len() > 255 {
        return Err(E::InvalidGroupId.code());
    }
    let id = cluster(broker)?;
    let mut client = broker.group_catalog()?.connection()?;
    let mut tx = client.transaction().map_err(db_error)?;
    // Deletion takes FOR UPDATE on this immutable branch generation.
    if broker.group_catalog()?.is_child()
        && tx
            .query_opt(
                "SELECT 1 FROM kafka_diskless.branches WHERE cluster_id=$1 FOR SHARE",
                &[&id],
            )
            .map_err(db_error)?
            .is_none()
    {
        return Err(E::CoordinatorNotAvailable.code());
    }
    // Also serialize first joins when no membership row exists. A hash
    // collision only serializes unrelated groups; every data key uses the UUID.
    let lock_key = format!("{id}/{group}");
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 1))",
        &[&lock_key],
    )
    .map_err(db_error)?;
    let original: Option<String> = tx
        .query_opt(
            "SELECT state FROM kafka_diskless.group_membership WHERE cluster_id=$1 AND group_id=$2",
            &[&id, &group],
        )
        .map_err(db_error)?
        .map(|r| r.get(0));
    let mut state: GroupState = match original.as_deref() {
        Some(s) => serde_json::from_str(s).map_err(|_| E::KafkaStorageError.code())?,
        None => GroupState::default(),
    };
    let before = state.clone();
    let now = tx
        .query_one(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint",
            &[],
        )
        .map_err(db_error)?
        .get(0);
    let result = f(&mut tx, &mut state, now)?;
    if state != before {
        let encoded = serde_json::to_string(&state).map_err(|_| E::KafkaStorageError.code())?;
        tx.execute("INSERT INTO kafka_diskless.group_membership (cluster_id, group_id, state) VALUES ($1,$2,$3)
                    ON CONFLICT (cluster_id,group_id) DO UPDATE SET state=excluded.state",
                    &[&id,&group,&encoded]).map_err(db_error)?;
    }
    tx.commit().map_err(db_error)?;
    Ok(result)
}

#[derive(Clone, Debug)]
pub(crate) struct Offset {
    pub offset: i64,
    pub epoch: i32,
    pub metadata: Option<String>,
}

type Key = (String, i32);
pub(crate) type Fetched = (String, i32, Option<Offset>, i16);

// Partition IDs for the current listener only, including its branch-local IDs.
// Acquire commit locks in the same order as a fork spanning several partitions.
fn partition_ids(
    tx: &mut Transaction<'_>,
    id: Uuid,
    requested: Option<&[Key]>,
    lock: bool,
) -> Result<BTreeMap<Key, Uuid>, i16> {
    let root: bool = tx
        .query_one(
            "SELECT cluster_id=$1 FROM kafka_diskless.cluster WHERE singleton",
            &[&id],
        )
        .map_err(db_error)?
        .get(0);
    let from = if root {
        "kafka_diskless.root_partitions p JOIN kafka_diskless.topics t ON t.id=p.topic_id"
    } else {
        "kafka_diskless.branch_partitions p JOIN kafka_diskless.branch_topics bt ON bt.topic_id=p.topic_id
         JOIN kafka_diskless.topics t ON t.id=bt.parent_topic_id"
    };
    let filter = if root { "true" } else { "bt.cluster_id=$4" };
    let mut sql = format!("SELECT t.name,p.partition_index,p.id FROM {from} WHERE {filter}
         AND ($1 OR (t.name,p.partition_index) IN (SELECT * FROM unnest($2::text[],$3::int[]))) ORDER BY p.id");
    if lock {
        sql.push_str(" FOR SHARE OF p");
    }
    let (names, indices): (Vec<_>, Vec<_>) = requested
        .unwrap_or_default()
        .iter()
        .map(|(n, p)| (n.as_str(), *p))
        .unzip();
    let all = requested.is_none();
    let mut params: Vec<&(dyn postgres::types::ToSql + Sync)> = vec![&all, &names, &indices];
    if !root {
        params.push(&id);
    }
    let rows = tx.query(&sql, &params).map_err(db_error)?;
    Ok(rows
        .iter()
        .map(|r| ((r.get(0), r.get(1)), r.get(2)))
        .collect())
}

pub(crate) fn commit(
    broker: &Broker,
    group: &str,
    member: &str,
    generation: i32,
    instance: Option<&str>,
    records: &[(String, i32, Offset)],
) -> Result<Vec<i16>, i16> {
    let id = cluster(broker)?;
    let keys: Vec<_> = records.iter().map(|(n, p, _)| (n.clone(), *p)).collect();
    with_state(broker, group, |tx, state, now| {
        if state.modern.active(now) {
            if instance.is_some() {
                return Err(E::UnsupportedVersion.code());
            }
            state.modern.validate(member, generation)?;
        } else {
            state.classic.active(now);
            if generation >= 0 || instance.is_some() {
                state.classic.check_instance(member, instance)?;
            }
            classic::validate_commit(&mut state.classic, member, generation, now)?;
        }
        let parts = partition_ids(tx, id, Some(&keys), true)?;
        let mut errors = Vec::with_capacity(records.len());
        for ((_, _, offset), key) in records.iter().zip(keys.iter()) {
            let Some(part) = parts.get(key) else {
                errors.push(E::UnknownTopicOrPartition.code());
                continue;
            };
            if offset.offset < 0 {
                errors.push(E::InvalidRequest.code());
                continue;
            }
            if offset.metadata.as_ref().is_some_and(|m| m.len() > 4096) {
                errors.push(E::OffsetMetadataTooLarge.code());
                continue;
            }
            let metadata = offset.metadata.as_ref().map(String::as_bytes);
            tx.execute("INSERT INTO kafka_diskless.group_offsets
                (cluster_id,group_id,partition_id,committed_offset,leader_epoch,metadata) VALUES ($1,$2,$3,$4,$5,$6)
                ON CONFLICT (cluster_id,group_id,partition_id) DO UPDATE
                SET committed_offset=excluded.committed_offset, leader_epoch=excluded.leader_epoch, metadata=excluded.metadata",
                &[&id,&group,part,&offset.offset,&offset.epoch,&metadata]).map_err(db_error)?;
            errors.push(0);
        }
        Ok(errors)
    })
}

pub(crate) fn fetch(
    broker: &Broker,
    group: &str,
    membership: Option<(&str, i32)>,
    requested: Option<&[Key]>,
) -> Result<Vec<Fetched>, i16> {
    let id = cluster(broker)?;
    with_state(broker, group, |tx, state, now| {
        if let Some((member, epoch)) = membership {
            state.modern.active(now);
            state.modern.validate(member, epoch)?;
        }
        let parts = partition_ids(tx, id, requested, false)?;
        let ids: Vec<_> = parts.values().copied().collect();
        let rows=tx.query("SELECT partition_id, committed_offset,leader_epoch,metadata FROM kafka_diskless.group_offsets
                            WHERE cluster_id=$1 AND group_id=$2 AND partition_id=ANY($3)",&[&id,&group,&ids]).map_err(db_error)?;
        let offsets: BTreeMap<Uuid, _> = rows
            .iter()
            .map(|r| {
                let metadata = r
                    .get::<_, Option<Vec<u8>>>(3)
                    .map(String::from_utf8)
                    .transpose()
                    .map_err(|_| E::KafkaStorageError.code())?;
                Ok((
                    r.get(0),
                    Offset {
                        offset: r.get(1),
                        epoch: r.get(2),
                        metadata,
                    },
                ))
            })
            .collect::<Result<_, i16>>()?;
        let resolve = |key: &Key| {
            let part = parts.get(key);
            let value = part.and_then(|p| offsets.get(p)).cloned();
            (
                key.0.clone(),
                key.1,
                value,
                if part.is_some() {
                    0
                } else {
                    E::UnknownTopicOrPartition.code()
                },
            )
        };
        Ok(match requested {
            Some(keys) => keys.iter().map(resolve).collect(),
            None => parts
                .keys()
                .map(resolve)
                .filter(|r| r.2.is_some())
                .collect(),
        })
    })
}
