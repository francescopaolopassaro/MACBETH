//! Accounts and secrets, as in the .NET server and in its format, so the two can share one Redis or one PostgreSQL:
//! every value is encrypted with AES-256-GCM (base64 of nonce, tag, cipher), in Redis under `macbeth:secrets:<name>`,
//! in PostgreSQL in the table `macbeth_secrets`; a user is the secret `orchestra.user.<name>`. Without a database
//! they are in memory and are lost when the server stops.

use crate::json::{quote, Json};
use crate::{b64_decode, b64_encode, now_ms};
use macbeth_core::password::{pbkdf2_sha256, sha256, verify};
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM};
use ring::rand::{SecureRandom, SystemRandom};
use std::collections::{BTreeMap, HashMap};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Mutex;
use std::time::Duration;

const PREFIX: &str = "macbeth:secrets:";
const ITERATIONS: u32 = 210_000;
pub const DEFAULT_USER: &str = "admin";
pub const DEFAULT_PASSWORD: &str = "admin";
const MINIMUM_PASSWORD: usize = 12;
const SESSION_MS: u64 = 8 * 3_600_000;
const MAX_ATTEMPTS: usize = 10_000;
const FAILURES_PER_USER: u32 = 5;
const FAILURES_PER_ADDRESS: u32 = 100;
const FAILURE_MS: u64 = 15 * 60_000;
/// Where the wrong passwords are counted, as in the .NET server. Not listed among the secrets.
const LOCKOUT_PREFIX: &str = "orchestra.lockout.";
const SESSION_PREFIX: &str = "orchestra.session.";

/// Counters and sessions: kept with the secrets, not listed among them.
pub fn is_internal(name: &str) -> bool {
    name.starts_with(LOCKOUT_PREFIX) || name.starts_with(SESSION_PREFIX)
}

fn session_name(token: &str) -> String {
    let hash: String = sha256(token.as_bytes()).iter().map(|b| format!("{b:02X}")).collect();
    format!("{SESSION_PREFIX}{hash}")
}

fn lockout_name(address: &str, name: Option<&str>) -> String {
    let text = format!("{address}\n{}", name.map(str::to_uppercase).unwrap_or_default());
    let hash: String = sha256(text.as_bytes()).iter().map(|b| format!("{b:02x}")).collect();
    format!("{LOCKOUT_PREFIX}{hash}")
}

fn attempt_key(address: &str, name: Option<&str>) -> (String, Option<String>) {
    (address.to_string(), name.map(str::to_uppercase))
}

fn failed(why: &str) -> io::Error {
    io::Error::other(why.to_string())
}

fn random<const N: usize>() -> io::Result<[u8; N]> {
    let mut bytes = [0u8; N];
    SystemRandom::new().fill(&mut bytes).map_err(|_| failed("no random numbers"))?;
    Ok(bytes)
}

pub fn is_valid_user_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 64 && name.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
}

pub fn is_valid_secret_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 128 && name.chars().all(|c| c.is_alphanumeric() || "._-".contains(c))
}

pub enum Store {
    Memory(Mutex<BTreeMap<String, String>>),
    Redis { address: String, password: Option<String> },
    Postgres(std::sync::Arc<crate::pg::Postgres>),
}

/// A reply of Redis.
pub(crate) enum Value {
    Text(Option<Vec<u8>>),
    Number(i64),
    List(Vec<Value>),
}

fn read_value(reader: &mut impl BufRead, depth: u8) -> io::Result<Value> {
    let mut line = String::new();
    reader.take(4096).read_line(&mut line)?;
    let line = line.strip_suffix("\r\n").ok_or_else(|| failed("Redis closed the connection"))?;
    let (kind, rest) = line.split_at(line.len().min(1));
    let number = || rest.parse::<i64>().map_err(|_| failed("bad reply from Redis"));
    match kind {
        "+" => Ok(Value::Text(Some(rest.as_bytes().to_vec()))),
        "-" => Err(failed(&format!("Redis: {rest}"))),
        ":" => Ok(Value::Number(number()?)),
        "$" => {
            let length = number()?;
            if length < 0 {
                return Ok(Value::Text(None));
            }
            if length > 16 * 1024 * 1024 {
                return Err(failed("reply from Redis too large"));
            }
            let mut data = vec![0; length as usize + 2];
            reader.read_exact(&mut data)?;
            data.truncate(length as usize);
            Ok(Value::Text(Some(data)))
        }
        "*" if depth < 4 => {
            let count = number()?.clamp(0, 1_000_000);
            Ok(Value::List((0..count).map(|_| read_value(reader, depth + 1)).collect::<io::Result<_>>()?))
        }
        _ => Err(failed("bad reply from Redis")),
    }
}

/// One connection for one operation: accounts and secrets are used seldom.
pub(crate) struct Redis {
    reader: BufReader<TcpStream>,
}

impl Redis {
    pub(crate) fn connect(address: &str, password: Option<&str>) -> io::Result<Self> {
        let at = address.to_socket_addrs()?.next().ok_or_else(|| failed("unknown Redis host"))?;
        let stream = TcpStream::connect_timeout(&at, Duration::from_secs(5))?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        let mut redis = Redis { reader: BufReader::new(stream) };
        if let Some(password) = password {
            redis.call(&["AUTH", password])?;
        }
        Ok(redis)
    }

    pub(crate) fn call(&mut self, words: &[&str]) -> io::Result<Value> {
        let mut request = format!("*{}\r\n", words.len()).into_bytes();
        for word in words {
            request.extend(format!("${}\r\n", word.len()).into_bytes());
            request.extend(word.as_bytes());
            request.extend(b"\r\n");
        }
        self.reader.get_mut().write_all(&request)?;
        read_value(&mut self.reader, 0)
    }
}

impl Store {
    fn redis(&self) -> io::Result<Option<Redis>> {
        match self {
            Store::Memory(_) | Store::Postgres(_) => Ok(None),
            Store::Redis { address, password } => Redis::connect(address, password.as_deref()).map(Some),
        }
    }

    pub(crate) fn get(&self, name: &str) -> io::Result<Option<String>> {
        match (self, self.redis()?) {
            (Store::Memory(map), _) => Ok(map.lock().unwrap().get(name).cloned()),
            (Store::Postgres(db), _) => db.with(|c| Ok(c.query_opt("SELECT \"Value\" FROM macbeth_secrets WHERE \"Name\" = $1", &[&name])?.map(|row| row.get(0)))),
            (_, Some(mut redis)) => match redis.call(&["GET", &format!("{PREFIX}{name}")])? {
                Value::Text(value) => Ok(value.map(|v| String::from_utf8_lossy(&v).into_owned())),
                _ => Err(failed("bad reply from Redis")),
            },
            _ => Err(failed("no store")),
        }
    }

    pub(crate) fn set(&self, name: &str, value: &str) -> io::Result<()> {
        match (self, self.redis()?) {
            (Store::Memory(map), _) => {
                map.lock().unwrap().insert(name.to_string(), value.to_string());
            }
            (Store::Postgres(db), _) => {
                db.with(|c| {
                    c.execute(
                        "INSERT INTO macbeth_secrets (\"Name\", \"Value\", \"UpdatedAt\") VALUES ($1, $2, now()) \
                         ON CONFLICT (\"Name\") DO UPDATE SET \"Value\" = excluded.\"Value\", \"UpdatedAt\" = now()",
                        &[&name, &value],
                    )
                })?;
            }
            (_, Some(mut redis)) => {
                redis.call(&["SET", &format!("{PREFIX}{name}"), value])?;
            }
            _ => return Err(failed("no store")),
        }
        Ok(())
    }

    fn delete(&self, name: &str) -> io::Result<bool> {
        match (self, self.redis()?) {
            (Store::Memory(map), _) => Ok(map.lock().unwrap().remove(name).is_some()),
            (Store::Postgres(db), _) => Ok(db.with(|c| c.execute("DELETE FROM macbeth_secrets WHERE \"Name\" = $1", &[&name]))? > 0),
            (_, Some(mut redis)) => Ok(matches!(redis.call(&["DEL", &format!("{PREFIX}{name}")])?, Value::Number(n) if n > 0)),
            _ => Err(failed("no store")),
        }
    }

    pub(crate) fn names(&self) -> io::Result<Vec<String>> {
        let mut names = match (self, self.redis()?) {
            (Store::Memory(map), _) => map.lock().unwrap().keys().cloned().collect(),
            (Store::Postgres(db), _) => db.with(|c| Ok(c.query("SELECT \"Name\" FROM macbeth_secrets", &[])?.iter().map(|row| row.get(0)).collect()))?,
            (_, Some(mut redis)) => {
                let (mut cursor, mut names) = ("0".to_string(), Vec::new());
                loop {
                    let Value::List(mut reply) = redis.call(&["SCAN", &cursor, "MATCH", &format!("{PREFIX}*"), "COUNT", "500"])? else { return Err(failed("bad reply from Redis")) };
                    let (Some(Value::List(keys)), Some(Value::Text(Some(next)))) = (reply.pop(), reply.pop()) else { return Err(failed("bad reply from Redis")) };
                    names.extend(keys.into_iter().filter_map(|k| match k {
                        Value::Text(Some(key)) => String::from_utf8(key).ok()?.strip_prefix(PREFIX).map(str::to_string),
                        _ => None,
                    }));
                    cursor = String::from_utf8_lossy(&next).into_owned();
                    if cursor == "0" {
                        break names;
                    }
                }
            }
            _ => return Err(failed("no store")),
        };
        names.sort();
        names.dedup();
        Ok(names)
    }
}

/// The AES-256-GCM key of 32 bytes.
pub(crate) fn cipher(bytes: &[u8]) -> io::Result<LessSafeKey> {
    UnboundKey::new(&AES_256_GCM, bytes).map(LessSafeKey::new).map_err(|_| failed("the master key is 32 bytes in base64"))
}

/// Encrypts as `AesGcmProtector` of .NET: base64 of nonce, tag and cipher.
pub(crate) fn seal(key: &LessSafeKey, plain: &str) -> io::Result<String> {
    let nonce = random::<12>()?;
    let mut data = plain.as_bytes().to_vec();
    let tag = key.seal_in_place_separate_tag(Nonce::assume_unique_for_key(nonce), Aad::empty(), &mut data).map_err(|_| failed("cannot encrypt"))?;
    Ok(b64_encode(&[&nonce[..], tag.as_ref(), &data].concat()))
}

pub(crate) fn open_sealed(key: &LessSafeKey, token: &str) -> io::Result<String> {
    let bad = || failed("a stored secret cannot be read: is the master key the right one?");
    let bytes = b64_decode(token).filter(|b| b.len() >= 28).ok_or_else(bad)?;
    let nonce: [u8; 12] = bytes[..12].try_into().map_err(|_| bad())?;
    // The cipher followed by its tag, as `open_in_place` wants them.
    let mut data = [&bytes[28..], &bytes[12..28]].concat();
    let plain = key.open_in_place(Nonce::assume_unique_for_key(nonce), Aad::empty(), &mut data).map_err(|_| bad())?;
    String::from_utf8(plain.to_vec()).map_err(|_| bad())
}

pub(crate) fn new_random<const N: usize>() -> io::Result<[u8; N]> {
    random::<N>()
}

pub struct User {
    hash: String,
    pub must_change: bool,
    /// `Admin` or `Reader`.
    pub role: String,
}

impl User {
    fn to_json(&self) -> String {
        format!("{{\"PasswordHash\":{},\"MustChangePassword\":{},\"Role\":{}}}", quote(&self.hash), self.must_change, quote(&self.role))
    }

    fn parse(text: &str) -> Option<User> {
        let json = Json::parse(text)?;
        Some(User {
            hash: json.get("PasswordHash")?.text()?.to_string(),
            must_change: matches!(json.get("MustChangePassword"), Some(Json::Bool(true))),
            role: json.get("Role")?.text()?.to_string(),
        })
    }
}

#[derive(Clone)]
pub struct Session {
    pub user: String,
}

pub struct Accounts {
    store: Store,
    key: LessSafeKey,
    /// Wrong passwords by address, and by address and user: how many and until when they count.
    failures: Mutex<HashMap<(String, Option<String>), (u32, u64)>>,
    /// The counters in the store are read and written by one at a time; the number counts the writes.
    lockouts: Mutex<u64>,
    /// Passwords are hashed one at a time: it is slow on purpose.
    hashing: Mutex<()>,
}

fn hash_password(password: &str) -> io::Result<String> {
    let salt = random::<16>()?;
    let key = pbkdf2_sha256(password.as_bytes(), &salt, ITERATIONS, 32);
    Ok(format!("pbkdf2-sha256${ITERATIONS}${}${}", b64_encode(&salt), b64_encode(&key)))
}

impl Accounts {
    /// `master_key` is that of the data: without one, a key of this run (only for a store in memory).
    pub fn open(store: Store, master_key: Option<&str>) -> io::Result<Self> {
        let initial = std::env::var("MACBETH_ADMIN_PASSWORD").ok().filter(|p| !p.is_empty());
        Self::open_with(store, master_key, initial.as_deref())
    }

    /// `initial` (MACBETH_ADMIN_PASSWORD): a new administrator starts with it instead of "admin", which only works on
    /// the server itself.
    fn open_with(store: Store, master_key: Option<&str>, initial: Option<&str>) -> io::Result<Self> {
        let bytes = match master_key {
            Some(text) => b64_decode(text.trim()).filter(|k| k.len() == 32).ok_or_else(|| failed("the master key is 32 bytes in base64"))?,
            None if matches!(store, Store::Memory(_)) => random::<32>()?.to_vec(),
            None => return Err(failed("secrets in a database need the master key: --master-key-file or MACBETH_MASTER_KEY")),
        };
        let key = cipher(&bytes)?;
        let accounts = Accounts { store, key, failures: Mutex::default(), lockouts: Mutex::default(), hashing: Mutex::default() };
        if accounts.user(DEFAULT_USER)?.is_none() {
            if initial.is_some_and(|p| p.len() < MINIMUM_PASSWORD) {
                return Err(failed("MACBETH_ADMIN_PASSWORD has at least 12 characters"));
            }
            let user = User { hash: hash_password(initial.unwrap_or(DEFAULT_PASSWORD))?, must_change: true, role: "Admin".to_string() };
            accounts.save(DEFAULT_USER, &user)?;
        }
        Ok(accounts)
    }

    fn protect(&self, plain: &str) -> io::Result<String> {
        seal(&self.key, plain)
    }

    fn unprotect(&self, token: &str) -> io::Result<String> {
        open_sealed(&self.key, token)
    }

    pub fn secret(&self, name: &str) -> io::Result<Option<String>> {
        self.store.get(name)?.map(|token| self.unprotect(&token)).transpose()
    }

    pub fn set_secret(&self, name: &str, value: &str) -> io::Result<()> {
        self.store.set(name, &self.protect(value)?)
    }

    pub fn delete_secret(&self, name: &str) -> io::Result<bool> {
        self.store.delete(name)
    }

    pub fn secret_names(&self) -> io::Result<Vec<String>> {
        self.store.names()
    }

    fn user(&self, name: &str) -> io::Result<Option<User>> {
        if !is_valid_user_name(name) {
            return Ok(None);
        }
        let name = format!("orchestra.user.{name}");
        Ok(self.secret(&name)?.as_deref().and_then(User::parse))
    }

    fn save(&self, name: &str, user: &User) -> io::Result<()> {
        self.set_secret(&format!("orchestra.user.{name}"), &user.to_json())
    }

    /// Slows down guessing: after 5 wrong passwords for a user from one address, or 100 from one address, attempts
    /// are refused for 15 minutes. It counts per address, so that somebody else cannot lock the account out.
    /// The attempt is counted as wrong here and forgiven by `succeeded`, so a burst cannot pass the limit.
    /// The wrong ones are also written in the store (`wrong`): in a database they hold across restarts and for every
    /// server that shares it.
    pub fn may_try(&self, address: &str, name: &str) -> bool {
        let stored = [(Some(name), FAILURES_PER_USER), (None, FAILURES_PER_ADDRESS)];
        if stored.into_iter().any(|(name, limit)| self.stored_failures(&lockout_name(address, name)).is_ok_and(|count| count >= limit)) {
            return false;
        }
        let now = now_ms();
        let mut failures = self.failures.lock().unwrap();
        let keys = [(attempt_key(address, Some(name)), FAILURES_PER_USER), (attempt_key(address, None), FAILURES_PER_ADDRESS)];
        if keys.iter().any(|(key, limit)| failures.get(key).is_some_and(|(count, until)| *until > now && count >= limit)) {
            return false;
        }
        if failures.len() >= MAX_ATTEMPTS {
            failures.retain(|_, (_, until)| *until > now);
        }
        for (key, _) in keys {
            if failures.len() < MAX_ATTEMPTS || failures.contains_key(&key) {
                let entry = failures.entry(key).or_insert((0, 0));
                *entry = (if entry.1 > now { entry.0 + 1 } else { 1 }, now + FAILURE_MS);
            }
        }
        true
    }

    /// The counter still in force under this name of the store.
    fn stored_failures(&self, name: &str) -> io::Result<u32> {
        let Some(json) = self.secret(name)?.as_deref().and_then(Json::parse) else { return Ok(0) };
        let number = |field: &str| match json.get(field) {
            Some(Json::Number(n)) => n.parse::<u64>().unwrap_or(0),
            _ => 0,
        };
        Ok(if number("Until") > now_ms() { number("Failed") as u32 } else { 0 })
    }

    /// Writes a wrong password in the store, for this server after a restart and for the others.
    pub fn wrong(&self, address: &str, name: &str) -> io::Result<()> {
        let mut writes = self.lockouts.lock().unwrap();
        for name in [Some(name), None] {
            let name = lockout_name(address, name);
            let count = self.stored_failures(&name)?.saturating_add(1);
            self.set_secret(&name, &format!("{{\"Failed\":{count},\"Until\":{}}}", now_ms() + FAILURE_MS))?;
        }
        // Now and then, the counters that no longer count are taken out of the database.
        *writes += 1;
        if *writes % 100 == 0 {
            for name in self.secret_names()?.into_iter().filter(|n| n.starts_with(LOCKOUT_PREFIX)) {
                if self.stored_failures(&name)? == 0 {
                    self.delete_secret(&name)?;
                }
            }
        }
        Ok(())
    }

    /// The right password forgives the mistakes of this user, and takes back this attempt from the address.
    pub fn succeeded(&self, address: &str, name: &str) {
        let _ = self.delete_secret(&lockout_name(address, Some(name)));
        let mut failures = self.failures.lock().unwrap();
        failures.remove(&attempt_key(address, Some(name)));
        if let Some((count, _)) = failures.get_mut(&attempt_key(address, None)) {
            *count = count.saturating_sub(1);
        }
    }

    /// The account, when the password is its own.
    pub fn check(&self, name: &str, password: &str) -> io::Result<Option<User>> {
        let user = self.user(name)?;
        let _one = self.hashing.lock().unwrap();
        Ok(user.filter(|u| verify(password, &u.hash)))
    }

    /// A new session token for the account. The session is in the store, as in the .NET server: with a database it
    /// survives a restart and every server on it knows it. Only the hash of the token is in its name.
    pub fn start(&self, name: &str, user: &User) -> io::Result<String> {
        let token: String = random::<32>()?.iter().map(|b| format!("{b:02x}")).collect();
        let role = if user.role == "Admin" { "Admin" } else { "Reader" };
        let value = format!("{{\"User\":{},\"Role\":{},\"Expires\":{}}}", quote(name), quote(role), now_ms() + SESSION_MS);
        self.set_secret(&session_name(&token), &value)?;
        // Now and then, the sessions that have ended are taken out of the database.
        let mut writes = self.lockouts.lock().unwrap();
        *writes += 1;
        if *writes % 100 == 0 {
            for name in self.secret_names()?.into_iter().filter(|n| n.starts_with(SESSION_PREFIX)) {
                if self.stored_session(&name)?.is_none() {
                    self.delete_secret(&name)?;
                }
            }
        }
        Ok(token)
    }

    /// The session under this name of the store, when it is still in force.
    fn stored_session(&self, name: &str) -> io::Result<Option<Session>> {
        let Some(json) = self.secret(name)?.as_deref().and_then(Json::parse) else { return Ok(None) };
        let text = |field: &str| json.get(field).and_then(Json::text);
        let expires = match json.get("Expires") {
            Some(Json::Number(n)) => n.parse::<u64>().unwrap_or(0),
            _ => 0,
        };
        Ok(match (text("User"), text("Role")) {
            (Some(user), Some(_)) if expires > now_ms() => Some(Session { user: user.to_string() }),
            _ => None,
        })
    }

    pub fn session(&self, token: &str) -> Option<Session> {
        self.stored_session(&session_name(token)).ok().flatten()
    }

    pub fn end(&self, token: &str) -> io::Result<()> {
        self.delete_secret(&session_name(token)).map(|_| ())
    }

    /// The account as it is now: whether it is an administrator and whether its password must be changed.
    pub fn account(&self, name: &str) -> io::Result<Option<(bool, bool)>> {
        Ok(self.user(name)?.map(|u| (u.role == "Admin", u.must_change)))
    }

    /// Every account: name, role, whether the password must be changed.
    pub fn accounts(&self) -> io::Result<Vec<(String, String, bool)>> {
        let mut found = Vec::new();
        for name in self.secret_names()? {
            if let Some(name) = name.strip_prefix("orchestra.user.") {
                if let Some(user) = self.user(name)? {
                    found.push((name.to_string(), user.role, user.must_change));
                }
            }
        }
        Ok(found)
    }

    /// Adds an account, or gives an existing one this password and role; the password must be changed at its next
    /// login. Returns why not, if not.
    pub fn set_account(&self, name: &str, password: &str, role: &str) -> io::Result<Option<String>> {
        if !is_valid_user_name(name) {
            return Ok(Some("A user name is 1-64 letters, digits, '.', '_' or '-'.".to_string()));
        }
        if role != "Admin" && role != "Reader" {
            return Ok(Some("The role is Admin or Reader.".to_string()));
        }
        if password.encode_utf16().count() < MINIMUM_PASSWORD {
            return Ok(Some(format!("The password must be at least {MINIMUM_PASSWORD} characters.")));
        }
        if name == DEFAULT_USER && role != "Admin" {
            return Ok(Some(format!("'{DEFAULT_USER}' stays an administrator.")));
        }
        self.save(name, &User { hash: hash_password(password)?, must_change: true, role: role.to_string() })?;
        Ok(None)
    }

    /// Gives an existing account another role; its password stays. Returns why not, if not.
    pub fn set_role(&self, name: &str, role: &str) -> io::Result<Option<String>> {
        if role != "Admin" && role != "Reader" {
            return Ok(Some("The role is Admin or Reader.".to_string()));
        }
        if name == DEFAULT_USER && role != "Admin" {
            return Ok(Some(format!("'{DEFAULT_USER}' stays an administrator.")));
        }
        let Some(mut user) = self.user(name)? else { return Ok(Some("A new user needs a password.".to_string())) };
        user.role = role.to_string();
        self.save(name, &user)?;
        Ok(None)
    }

    /// False when there is no such account. The default one is refused by the caller: it would come back with its
    /// default password.
    pub fn delete_account(&self, name: &str) -> io::Result<bool> {
        if !is_valid_user_name(name) {
            return Ok(false);
        }
        self.delete_secret(&format!("orchestra.user.{name}"))
    }

    /// None when done, or why the new password was refused.
    pub fn change_password(&self, name: &str, current: &str, new: &str) -> io::Result<Option<String>> {
        let Some(mut user) = self.check(name, current)? else { return Ok(Some("The current password is wrong.".to_string())) };
        if new.chars().count() < MINIMUM_PASSWORD {
            return Ok(Some(format!("The new password must be at least {MINIMUM_PASSWORD} characters.")));
        }
        if new == DEFAULT_PASSWORD || new.eq_ignore_ascii_case(name) {
            return Ok(Some("Choose a password that is not the default or the user name.".to_string()));
        }
        let _one = self.hashing.lock().unwrap();
        user.hash = hash_password(new)?;
        user.must_change = false;
        self.save(name, &user)?;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_chosen_initial_password_replaces_admin_and_must_still_be_changed() {
        let accounts = Accounts::open_with(Store::Memory(Mutex::default()), None, Some("a-first-password-1234")).unwrap();
        let user = accounts.user(DEFAULT_USER).unwrap().unwrap();
        assert!(macbeth_core::password::verify("a-first-password-1234", &user.hash));
        assert!(!macbeth_core::password::verify(DEFAULT_PASSWORD, &user.hash));
        assert!(user.must_change);
        assert!(Accounts::open_with(Store::Memory(Mutex::default()), None, Some("short")).is_err());
    }

    #[test]
    fn secrets_come_back_only_with_the_same_key() {
        let key = b64_encode(&[7u8; 32]);
        let accounts = Accounts::open(Store::Memory(Mutex::default()), Some(&key)).unwrap();
        accounts.set_secret("a", "value").unwrap();
        assert_eq!(accounts.secret("a").unwrap().as_deref(), Some("value"));
        let stored = accounts.store.get("a").unwrap().unwrap();
        assert!(!stored.contains("value"));
        let other = Accounts::open(Store::Memory(Mutex::default()), Some(&b64_encode(&[8u8; 32]))).unwrap();
        assert!(other.unprotect(&stored).is_err());
    }
}
