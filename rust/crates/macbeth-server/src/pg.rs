//! PostgreSQL, the other database a customer can choose instead of Redis: the same tables and statements as the .NET
//! server, so the two can share one database. Expiry is decided by the clock of the database.

use postgres::config::{Config, SslMode};
use postgres::error::SqlState;
use postgres::{Client, NoTls};
use std::io;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio_postgres_rustls::MakeRustlsConnect;

/// The lock stops two servers creating the tables at once.
const SCHEMA: &str = "
    SELECT pg_advisory_xact_lock(4918273645);
    CREATE TABLE IF NOT EXISTS macbeth_secrets (
        \"Name\" character varying(128) NOT NULL,
        \"Value\" text NOT NULL,
        \"UpdatedAt\" timestamp with time zone NOT NULL,
        CONSTRAINT \"PK_macbeth_secrets\" PRIMARY KEY (\"Name\"));
    CREATE TABLE IF NOT EXISTS macbeth_state (
        tenant text NOT NULL, kind text NOT NULL, name text NOT NULL,
        counter bigint NOT NULL DEFAULT 0, expires_at timestamptz NOT NULL,
        PRIMARY KEY (tenant, kind, name));
    CREATE INDEX IF NOT EXISTS macbeth_state_expiry ON macbeth_state (expires_at);
    CREATE TABLE IF NOT EXISTS macbeth_shadows (
        tenant text NOT NULL, device text NOT NULL, reported text, desired text, version bigint NOT NULL,
        PRIMARY KEY (tenant, device));
    CREATE TABLE IF NOT EXISTS macbeth_locks (
        tenant text NOT NULL, name text NOT NULL, owner text NOT NULL, token bigint NOT NULL, expires_at timestamptz NOT NULL,
        PRIMARY KEY (tenant, name));
";

fn failed(why: impl ToString) -> io::Error {
    io::Error::other(why.to_string())
}

fn reason(error: postgres::Error) -> io::Error {
    let detail = std::error::Error::source(&error).map(|e| format!(": {e}")).unwrap_or_default();
    failed(format!("PostgreSQL {error}{detail}"))
}

/// Reads the connection string of .NET (`Host=h;Port=5432;Username=u;Password=p;Database=d`), of libpq
/// (`host=h user=u ...`) or a `postgresql://` address.
pub fn parse(text: &str) -> io::Result<Config> {
    let text = text.trim();
    let dotnet = text.contains(';') || text.to_ascii_lowercase().starts_with("host=") && !text.contains(' ');
    if !dotnet {
        return Config::from_str(text).map_err(reason);
    }
    let mut config = Config::new();
    for part in text.split(';').filter(|p| !p.trim().is_empty()) {
        let (name, value) = part.split_once('=').ok_or_else(|| failed("a part of the connection string has no '='"))?;
        let value = value.trim();
        match name.trim().to_ascii_lowercase().replace([' ', '_'], "").as_str() {
            "host" | "server" => {
                config.host(value);
            }
            "port" => {
                config.port(value.parse().map_err(|_| failed("bad port"))?);
            }
            "username" | "userid" | "user" => {
                config.user(value);
            }
            "password" => {
                config.password(value);
            }
            "database" | "db" => {
                config.dbname(value);
            }
            "sslmode" => {
                config.ssl_mode(match value.to_ascii_lowercase().as_str() {
                    "disable" => SslMode::Disable,
                    "allow" | "prefer" => SslMode::Prefer,
                    "require" | "verifyca" | "verifyfull" | "verify-ca" | "verify-full" => SslMode::Require,
                    _ => return Err(failed("unknown SSL Mode")),
                });
            }
            // A setting of the .NET driver that has no meaning here.
            _ => {}
        }
    }
    Ok(config)
}

fn root_certificate(text: &str) -> Option<&str> {
    text.split(';').filter_map(|p| p.split_once('=')).find(|(name, _)| name.trim().eq_ignore_ascii_case("root certificate")).map(|(_, path)| path.trim())
}

pub struct Postgres {
    config: Config,
    tls: Option<MakeRustlsConnect>,
    client: Mutex<Option<Client>>,
}

impl Postgres {
    /// `ca` is the PEM of the authority that signed the certificate of the database: with it the connection is
    /// encrypted and the certificate verified; without it the connection is in clear.
    pub fn open(connection: &str, ca: Option<&[u8]>) -> io::Result<Arc<Self>> {
        let mut config = parse(connection)?;
        // The connection string of .NET can name the authority itself.
        let named = match (ca, root_certificate(connection)) {
            (None, Some(path)) => Some(std::fs::read(path)?),
            _ => None,
        };
        let ca = ca.or(named.as_deref());
        config.connect_timeout(Duration::from_secs(5));
        let tls = match ca {
            Some(pem) => {
                config.ssl_mode(SslMode::Require);
                Some(MakeRustlsConnect::new(crate::mqtt_tls::client_config(pem)?))
            }
            None if config.get_ssl_mode() == SslMode::Require => return Err(failed("TLS to PostgreSQL needs the authority of its certificate: --postgres-ca")),
            None => {
                config.ssl_mode(SslMode::Disable);
                None
            }
        };
        let postgres = Postgres { config, tls, client: Mutex::new(None) };
        postgres.with(|client| {
            let mut transaction = client.transaction()?;
            transaction.batch_execute(SCHEMA)?;
            transaction.commit()
        })?;
        Ok(Arc::new(postgres))
    }

    fn connect(&self) -> io::Result<Client> {
        match &self.tls {
            Some(tls) => self.config.connect(tls.clone()),
            None => self.config.connect(NoTls),
        }
        .map_err(reason)
    }

    /// Runs on the one connection, opening it again after it was lost.
    pub fn with<T>(&self, work: impl FnOnce(&mut Client) -> Result<T, postgres::Error>) -> io::Result<T> {
        let mut slot = self.client.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        // A connection closed by the database while idle shows only when used: try it first.
        let alive = slot.as_mut().is_some_and(|c| !c.is_closed() && c.is_valid(Duration::from_secs(5)).is_ok());
        if !alive {
            *slot = Some(self.connect()?);
        }
        let client = slot.as_mut().ok_or_else(|| failed("no connection"))?;
        work(client).map_err(|e| {
            if e.code().is_none_or(|c| *c == SqlState::ADMIN_SHUTDOWN) {
                *slot = None;
            }
            reason(e)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_strings_of_both_kinds_are_read() {
        let dotnet = parse("Host=db.example;Port=6000;Username=u;Password=a b=c;Database=d;SSL Mode=Require;Pooling=true").unwrap();
        assert_eq!(dotnet.get_ports(), [6000]);
        assert_eq!(dotnet.get_user(), Some("u"));
        assert_eq!(dotnet.get_password(), Some("a b=c".as_bytes()));
        assert_eq!(dotnet.get_dbname(), Some("d"));
        assert_eq!(dotnet.get_ssl_mode(), SslMode::Require);
        assert_eq!(parse("host=h user=u dbname=d").unwrap().get_dbname(), Some("d"));
        assert_eq!(parse("postgresql://u:p@h:7/d").unwrap().get_ports(), [7]);
    }
}
