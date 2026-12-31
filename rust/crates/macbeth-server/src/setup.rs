//! The first-run wizard (`--setup`) and its file, the same as the .NET server: which database the customer chose
//! (memory, PostgreSQL or Redis), its connection string encrypted with the master key, and the hash of the first
//! admin key. A file written by either server is read by the other.

use crate::accounts::{cipher, new_random, open_sealed, seal, Store};
use crate::json::{quote, Json};
use crate::pg::Postgres;
use crate::{b64_decode, b64_encode, now_ms};
use macbeth_core::password::sha256;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};

pub const MEMORY: &str = "memory";
pub const POSTGRES: &str = "postgres";
pub const REDIS: &str = "redis";

pub struct Setup {
    pub provider: String,
    /// In clear: it is encrypted only in the file.
    pub connection: String,
    pub admin_key_hash: String,
}

fn invalid(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, why.to_string())
}

/// The hash of an API key as .NET writes it: SHA-256 in capital hexadecimal.
pub fn hash_key(key: &str) -> String {
    sha256(key.as_bytes()).iter().map(|b| format!("{b:02X}")).collect()
}

/// `master.key` beside the setup file.
pub fn key_file(setup_file: &Path) -> PathBuf {
    setup_file.with_file_name("master.key")
}

/// The environment variable first, then the file beside the setup.
pub fn master_key(setup_file: &Path) -> io::Result<Option<String>> {
    if let Ok(key) = std::env::var("MACBETH_MASTER_KEY") {
        if !key.trim().is_empty() {
            return Ok(Some(key.trim().to_string()));
        }
    }
    match std::fs::read_to_string(key_file(setup_file)) {
        Ok(key) => Ok(Some(key.trim().to_string())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn key_bytes(text: &str) -> io::Result<Vec<u8>> {
    b64_decode(text.trim()).filter(|k| k.len() == 32).ok_or_else(|| invalid("the master key is 32 bytes in base64"))
}

/// Address and password from `host:port` or from the connection string of .NET (`host:port,password=...`).
pub fn parse_redis(text: &str) -> io::Result<(String, Option<String>)> {
    let mut parts = text.trim().split(',');
    let host = parts.next().unwrap_or("").trim();
    if host.is_empty() {
        return Err(invalid("the Redis connection string has no host"));
    }
    let address = if host.contains(':') { host.to_string() } else { format!("{host}:6379") };
    let mut password = None;
    for part in parts {
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        match name.trim().to_ascii_lowercase().as_str() {
            "password" => password = Some(value.to_string()),
            "ssl" if value.eq_ignore_ascii_case("true") => return Err(invalid("this server has no TLS to Redis")),
            "user" => return Err(invalid("this server logs in to Redis with a password only")),
            _ => {}
        }
    }
    Ok((address, password))
}

pub fn load(file: &Path, key: Option<&str>) -> io::Result<Option<Setup>> {
    let text = match std::fs::read_to_string(file) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let bad = || invalid("the setup file cannot be read");
    let json = Json::parse(text.trim_start_matches('\u{feff}')).ok_or_else(bad)?;
    let field = |name: &str| json.get(name).and_then(Json::text).map(str::to_string).ok_or_else(bad);
    let provider = field("Provider")?;
    if ![MEMORY, POSTGRES, REDIS].contains(&provider.as_str()) {
        return Err(invalid("the setup file names a database this server does not know"));
    }
    let protected = field("ProtectedConnectionString")?;
    let connection = if protected.is_empty() {
        String::new()
    } else {
        let key = key.ok_or_else(|| invalid("the setup needs its master key: MACBETH_MASTER_KEY or master.key"))?;
        open_sealed(&cipher(&key_bytes(key)?)?, &protected)?
    };
    Ok(Some(Setup { provider, connection, admin_key_hash: field("AdminKeyHash")? }))
}

impl Setup {
    /// The store of accounts and secrets.
    pub fn store(&self, ca: Option<&[u8]>) -> io::Result<Store> {
        Ok(match self.provider.as_str() {
            POSTGRES => Store::Postgres(Postgres::open(&self.connection, ca)?),
            REDIS => {
                let (address, password) = parse_redis(&self.connection)?;
                Store::Redis { address, password }
            }
            _ => Store::Memory(Default::default()),
        })
    }
}

/// Encrypts with a new master key every stored secret and the connection string of the setup file. To be run with
/// the servers stopped; after an interruption it can be run again. `secrets` is the database of the command line,
/// `old_key` that of `--master-key-file`; without them, those of the setup.
pub fn rotate(output: &mut impl Write, file: &Path, secrets: Option<Store>, old_key: Option<String>, new_key_file: &Path, ca: Option<&[u8]>) -> io::Result<()> {
    let from_setup = old_key.is_none();
    let old_text = match old_key {
        Some(key) => key,
        None => master_key(file)?.ok_or_else(|| invalid("the old master key is needed: MACBETH_MASTER_KEY, master.key or --master-key-file"))?,
    };
    if !new_key_file.exists() {
        write_private(new_key_file, &b64_encode(&new_random::<32>()?))?;
    }
    let new_text = std::fs::read_to_string(new_key_file)?.trim().to_string();
    let (old, new) = (cipher(&key_bytes(&old_text)?)?, cipher(&key_bytes(&new_text)?)?);

    // The setup file may already carry the new key, after an interruption.
    let chosen = load(file, Some(&new_text)).or_else(|_| load(file, Some(&old_text)))?;
    let store = match (secrets, &chosen) {
        (Some(store), _) => store,
        (None, Some(chosen)) => chosen.store(ca)?,
        (None, None) => return Err(invalid("there is no database to rotate: give --secrets-redis or --secrets-postgres-file, or run --setup first")),
    };
    // Everything is read first: with a wrong key nothing is changed.
    let mut pending = Vec::new();
    for name in store.names()? {
        if let Some(token) = store.get(&name)? {
            if open_sealed(&new, &token).is_err() {
                pending.push((name, open_sealed(&old, &token)?));
            }
        }
    }
    for (name, value) in &pending {
        store.set(name, &seal(&new, value)?)?;
    }
    if let Some(chosen) = chosen.filter(|c| !c.connection.is_empty()) {
        let text = std::fs::read_to_string(file)?;
        let json = Json::parse(text.trim_start_matches('\u{feff}')).ok_or_else(|| invalid("the setup file cannot be read"))?;
        let field = |name: &str| json.get(name).and_then(Json::text).unwrap_or("").to_string();
        let text = format!(
            "{{\"Provider\":{},\"ProtectedConnectionString\":{},\"AdminKeyHash\":{},\"CreatedUtc\":{}}}",
            quote(&chosen.provider),
            quote(&seal(&new, &chosen.connection)?),
            quote(&chosen.admin_key_hash),
            quote(&field("CreatedUtc"))
        );
        let temporary = file.with_extension("tmp");
        write_private(&temporary, &text)?;
        std::fs::rename(&temporary, file)?;
    }
    writeln!(output, "{} values encrypted with the new key.", pending.len())?;
    if from_setup && key_file(file).exists() && std::env::var("MACBETH_MASTER_KEY").map_or(true, |k| k.trim().is_empty()) {
        std::fs::write(key_file(file), &new_text)?;
        writeln!(output, "{} now holds the new key.", key_file(file).display())
    } else {
        writeln!(output, "Give the servers the key in {} from now on.", new_key_file.display())
    }
}

fn ask(input: &mut impl BufRead, output: &mut impl Write, prompt: &str, default: Option<&str>) -> io::Result<String> {
    match default {
        Some(default) => write!(output, "{prompt} [{default}]: ")?,
        None => write!(output, "{prompt}: ")?,
    }
    output.flush()?;
    let mut line = String::new();
    input.read_line(&mut line)?;
    match (line.trim(), default) {
        ("", Some(default)) => Ok(default.to_string()),
        ("", None) => Err(invalid(&format!("{prompt} is required"))),
        (answer, _) => Ok(answer.to_string()),
    }
}

/// `yyyy-mm-ddThh:mm:ssZ` of a time in milliseconds since 1970.
fn utc(ms: u64) -> String {
    let seconds = ms / 1000;
    // Days to a date of the Gregorian calendar, counting years from March.
    let z = seconds / 86_400 + 719_468;
    let era = z / 146_097;
    let day_of_era = z % 146_097;
    let year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z", seconds / 3600 % 24, seconds / 60 % 60, seconds % 60)
}

/// Asks for the database, tries the connection, makes the first admin key and saves the file.
pub fn wizard(input: &mut impl BufRead, output: &mut impl Write, file: &Path, ca: Option<&[u8]>) -> io::Result<()> {
    writeln!(output, "MACBETH setup")?;
    writeln!(output, "  1) memory    development only, data is lost on restart")?;
    writeln!(output, "  2) postgres  state and secrets in PostgreSQL, recommended for production")?;
    writeln!(output, "  3) redis     state and secrets in Redis")?;
    let provider = match ask(input, output, "Choose the database [1-3]", Some("2"))?.as_str() {
        "1" => MEMORY,
        "2" => POSTGRES,
        "3" => REDIS,
        other => return Err(invalid(&format!("'{other}' is not a valid choice"))),
    };
    let mut connection = String::new();
    if provider != MEMORY {
        let prompt = if provider == POSTGRES { "PostgreSQL connection string" } else { "Redis connection string" };
        connection = ask(input, output, prompt, None)?;
        writeln!(output, "Testing the connection...")?;
        if provider == POSTGRES {
            Postgres::open(&connection, ca)?;
        } else {
            let (address, password) = parse_redis(&connection)?;
            crate::accounts::Redis::connect(&address, password.as_deref())?.call(&["PING"])?;
        }
        writeln!(output, "Connection OK.")?;
    }

    if let Some(directory) = file.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(directory)?;
    }
    let key = match master_key(file)? {
        Some(key) => key,
        None => {
            let key = b64_encode(&new_random::<32>()?);
            write_private(&key_file(file), &key)?;
            key
        }
    };
    let protected = if connection.is_empty() { String::new() } else { seal(&cipher(&key_bytes(&key)?)?, &connection)? };
    let admin: String = new_random::<32>()?.iter().map(|b| format!("{b:02x}")).collect();
    let text = format!(
        "{{\"Provider\":{},\"ProtectedConnectionString\":{},\"AdminKeyHash\":{},\"CreatedUtc\":{}}}",
        quote(provider),
        quote(&protected),
        quote(&hash_key(&admin)),
        quote(&utc(now_ms()))
    );
    let temporary = file.with_extension("tmp");
    write_private(&temporary, &text)?;
    std::fs::rename(&temporary, file)?;
    writeln!(output, "Admin API key (shown once, store it now): {admin}")?;
    writeln!(output, "Setup saved to {}. Master key: MACBETH_MASTER_KEY or master.key.", file.display())
}

/// A file only its owner reads, where the system has such a thing.
fn write_private(file: &Path, text: &str) -> io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut f = options.open(file)?;
    f.write_all(text.as_bytes())?;
    f.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_and_redis_strings_are_read() {
        assert_eq!(utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(utc(951_827_696_000), "2000-02-29T12:34:56Z");
        assert_eq!(utc(2_524_607_999_000), "2049-12-31T23:59:59Z");
        assert_eq!(parse_redis("db:7000,password=a=b,abortConnect=false").unwrap(), ("db:7000".to_string(), Some("a=b".to_string())));
        assert_eq!(parse_redis("db").unwrap(), ("db:6379".to_string(), None));
        assert!(parse_redis("db,ssl=true").is_err());
    }
}
