pub mod branch;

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

    pub fn prepare_schema(tx: &mut Transaction<'_>) -> io::Result<()> {
        tx.batch_execute("SELECT pg_advisory_xact_lock(1801545313, 1)")
            .map_err(database_error)?;
        let installed = tx
            .query_one(
                "SELECT to_regclass('kafka_diskless.root_checkpoints') IS NOT NULL,
                        to_regclass('kafka_diskless.branch_topics') IS NOT NULL,
                        to_regclass('kafka_diskless.root_partitions') IS NOT NULL,
                        to_regclass('kafka_diskless.group_offsets') IS NOT NULL",
                &[],
            )
            .map_err(database_error)?;
        if !installed.get::<_, bool>(0) {
            tx.batch_execute(include_str!("diskless/schema.sql"))
                .map_err(database_error)?;
            tx.batch_execute(include_str!("diskless/history.sql"))
                .map_err(database_error)?;
        }
        if !installed.get::<_, bool>(1) {
            tx.batch_execute(include_str!("diskless/branch_topics.sql"))
                .map_err(database_error)?;
        }
        if !installed.get::<_, bool>(2) {
            tx.batch_execute(include_str!("diskless/partitions.sql"))
                .map_err(database_error)?;
        }
        if !installed.get::<_, bool>(3) {
            tx.batch_execute(include_str!("diskless/groups.sql"))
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
