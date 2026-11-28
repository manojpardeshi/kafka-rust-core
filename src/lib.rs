#[path = "diskless/blob.rs"]
pub mod blob;
pub mod branch;
pub mod lifecycle;

/// Included verbatim in the installed broker and management CLI.
pub const LICENSE_TEXT: &str = include_str!("../LICENSE");

/// Connection settings shared by the broker and the metadata-only branch client.
pub mod catalog_db {
    use postgres::{Client, Config, NoTls, Transaction};
    use std::io;
    use std::time::Duration;
    use uuid::Uuid;

    // PostgreSQL error details (including a DSN or query parameters) can contain secrets.
    pub fn database_error(err: postgres::Error) -> io::Error {
        let code = err.code().map_or("unavailable", |state| state.code());
        io::Error::other(format!("diskless PostgreSQL error ({code})"))
    }

    pub fn config(url: &str) -> io::Result<Config> {
        let mut config: Config = url.parse().map_err(database_error)?;
        config.connect_timeout(Duration::from_secs(5));
        Ok(config)
    }

    pub fn connect(config: &Config) -> io::Result<Client> {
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

    // Versions 1–5 predate the migration ledger. Adopt that layout once, then
    // advance one immutable, ordered list in the same transaction as the DDL.
    const MIGRATIONS: &[&str] = &[
        include_str!("diskless/schema.sql"),
        include_str!("diskless/history.sql"),
        include_str!("diskless/branch_topics.sql"),
        include_str!("diskless/partitions.sql"),
        include_str!("diskless/groups.sql"),
        include_str!("diskless/timestamps.sql"),
        include_str!("diskless/objects.sql"),
        include_str!("diskless/notifications.sql"),
        include_str!("diskless/offset_metadata.sql"),
        include_str!("diskless/notify_heads.sql"),
    ];
    fn recorded_version(tx: &mut Transaction<'_>) -> io::Result<Option<i32>> {
        let present: bool = tx
            .query_one(
                "SELECT to_regclass('kafka_diskless.schema_version') IS NOT NULL",
                &[],
            )
            .map_err(database_error)?
            .get(0);
        if !present {
            return Ok(None);
        }
        let version: i32 = tx
            .query_one(
                "SELECT version FROM kafka_diskless.schema_version WHERE singleton",
                &[],
            )
            .map_err(database_error)?
            .get(0);
        if !(0..=MIGRATIONS.len() as i32).contains(&version) {
            return Err(io::Error::other("unsupported diskless schema version"));
        }
        Ok(Some(version))
    }
    pub fn schema_current(tx: &mut Transaction<'_>) -> io::Result<bool> {
        Ok(recorded_version(tx)? == Some(MIGRATIONS.len() as i32))
    }
    pub fn prepare_schema(tx: &mut Transaction<'_>) -> io::Result<()> {
        tx.batch_execute("SELECT pg_advisory_xact_lock(1801545313, 1)")
            .map_err(database_error)?;
        let version = match recorded_version(tx)? {
            Some(version) => version,
            None => {
                let version: i32 = tx
                    .query_one(
                        "SELECT CASE
                    WHEN to_regclass('kafka_diskless.group_offsets') IS NOT NULL THEN 5
                    WHEN to_regclass('kafka_diskless.root_partitions') IS NOT NULL THEN 4
                    WHEN to_regclass('kafka_diskless.branch_topics') IS NOT NULL THEN 3
                    WHEN to_regclass('kafka_diskless.root_checkpoints') IS NOT NULL THEN 2
                    ELSE 0 END",
                        &[],
                    )
                    .map_err(database_error)?
                    .get(0);
                tx.batch_execute("CREATE SCHEMA IF NOT EXISTS kafka_diskless;
                    CREATE TABLE kafka_diskless.schema_version (singleton boolean PRIMARY KEY CHECK (singleton), version integer NOT NULL)").map_err(database_error)?;
                tx.execute(
                    "INSERT INTO kafka_diskless.schema_version VALUES (true,$1)",
                    &[&version],
                )
                .map_err(database_error)?;
                version
            }
        };
        for (index, ddl) in MIGRATIONS.iter().enumerate().skip(version as usize) {
            tx.batch_execute(ddl).map_err(database_error)?;
            tx.execute(
                "UPDATE kafka_diskless.schema_version SET version=$1 WHERE singleton",
                &[&(index as i32 + 1)],
            )
            .map_err(database_error)?;
        }
        Ok(())
    }

    /// Persist actual commit timestamps promptly. This separate transaction is
    /// intentionally replayable after loss of the writer or its connection.
    pub fn seal_root(client: &mut Client, partition: Uuid) -> Result<(), postgres::Error> {
        seal_roots(client, std::slice::from_ref(&partition))
    }

    pub fn seal_roots(client: &mut Client, partitions: &[Uuid]) -> Result<(), postgres::Error> {
        // Match the lock order of forks that span these partitions.
        client.query(
            "SELECT kafka_diskless.seal_root_checkpoints(id, false)
             FROM (SELECT id FROM unnest($1::uuid[]) AS parts(id) ORDER BY id) AS ordered",
            &[&partitions],
        )?;
        Ok(())
    }

    pub fn recover_root_history(client: &mut Client) -> io::Result<()> {
        let rows = client
            .query(
                "SELECT DISTINCT partition_id FROM kafka_diskless.root_checkpoints
             WHERE publication_xid IS NOT NULL AND current_setting('track_commit_timestamp') = 'on'
             UNION
             SELECT c.partition_id FROM kafka_diskless.root_checkpoints c JOIN kafka_diskless.root_partitions p
               ON (p.id, p.next_offset) = (c.partition_id, c.end_offset)
             WHERE c.publication_xid IS NULL AND c.committed_at IS NULL
               AND current_setting('track_commit_timestamp') = 'on'",
                &[],
            )
            .map_err(database_error)?;
        for row in rows {
            let partition: Uuid = row.get(0);
            let rebased: bool = client
                .query_one(
                    "SELECT kafka_diskless.seal_root_checkpoints($1, true)",
                    &[&partition],
                )
                .map_err(database_error)?
                .get(0);
            if rebased {
                seal_root(client, partition).map_err(database_error)?;
            }
        }
        Ok(())
    }
}
