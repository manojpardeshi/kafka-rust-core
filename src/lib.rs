pub mod branch;

/// Connection settings shared by the broker and the metadata-only branch client.
pub mod catalog_db {
    use postgres::{Client, Config, NoTls, Transaction};
    use std::io;
    use std::time::Duration;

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
        tx.batch_execute(include_str!("diskless/schema.sql"))
            .map_err(database_error)
    }
}
