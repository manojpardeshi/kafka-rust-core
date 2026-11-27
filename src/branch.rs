//! Metadata-only forks of a single root topic at its committed end.
use std::io;
use uuid::Uuid;

use crate::catalog_db::{config, connect, database_error, prepare_schema};

pub const ROOT: &str = "prod";

#[derive(Debug)]
pub struct Fork {
    /// Exclusive offset of the inherited prefix and first possible child write.
    pub fork_offset: i64,
}

pub fn create_branch(url: &str, name: &str, parent: &str, topic: &str) -> io::Result<Fork> {
    if parent != ROOT {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "only forks from prod are supported",
        ));
    }
    if name == ROOT
        || !(1..=249).contains(&name.len())
        || matches!(name, "." | "..")
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid or reserved branch name",
        ));
    }
    let mut client = connect(&config(url)?)?;
    let mut tx = client.transaction().map_err(database_error)?;
    let root_exists: bool = tx
        .query_one(
            "SELECT to_regclass('kafka_diskless.cluster') IS NOT NULL",
            &[],
        )
        .map_err(database_error)?
        .get(0);
    if !root_exists {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "root catalog does not exist",
        ));
    }
    let cluster = tx
        .query_opt(
            "SELECT version, to_regclass('kafka_diskless.branches') IS NOT NULL
         FROM kafka_diskless.cluster WHERE singleton",
            &[],
        )
        .map_err(database_error)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "root catalog does not exist"))?;
    if cluster.get::<_, i16>(0) != 1 {
        return Err(io::Error::other("unsupported diskless catalog version"));
    }
    // Upgrade a v1 catalog even when its broker is offline.
    if !cluster.get::<_, bool>(1) {
        prepare_schema(&mut tx)?;
    }
    let root = tx
        .query_opt(
            "SELECT id, next_offset FROM kafka_diskless.topics WHERE name = $1 FOR UPDATE",
            &[&topic],
        )
        .map_err(database_error)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown root topic"))?;
    let fork_offset: i64 = root.get(1);
    let created = tx
        .execute(
            "INSERT INTO kafka_diskless.branches
         (name, cluster_id, topic_id, parent_topic_id, fork_offset, next_offset)
         VALUES ($1, $2, $3, $4, $5, $5) ON CONFLICT (name) DO NOTHING",
            &[
                &name,
                &Uuid::new_v4(),
                &Uuid::new_v4(),
                &root.get::<_, Uuid>(0),
                &fork_offset,
            ],
        )
        .map_err(database_error)?;
    if created == 0 {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "branch already exists",
        ));
    }
    tx.commit().map_err(database_error)?;
    Ok(Fork { fork_offset })
}
