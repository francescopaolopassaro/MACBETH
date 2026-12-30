//! What the HTTP API of the .NET server manages besides messaging: retained messages, streams, and the small state
//! services of tenants. Retained messages and streams are kept on disk and, in a cluster, replicated; presence,
//! deduplication, rate limits and device shadows live in the memory of the node, as in the .NET server without Redis.

use crate::accounts::{Redis, Value};
use crate::pg::Postgres;
use crate::{b64_decode, b64_encode, now_ms, State};
use macbeth_core::topic::matches;
use std::collections::{BTreeMap, HashMap};
use std::io::{self, Write};
use std::path::PathBuf;

/// Records read from the log in one step of a stream read, and at most in one call.
const SCAN: usize = 256;
const MAX_SCAN: usize = 100_000;
/// Entries of one kind of state: past it, new ones are refused.
const MAX_ENTRIES: usize = 1_000_000;

#[derive(Debug, Clone, PartialEq)]
pub struct Rule {
    /// `direct`, `topic` or `fanout`.
    pub kind: String,
    pub pattern: String,
}

#[derive(Default)]
pub struct Streams {
    pub rules: BTreeMap<String, Vec<Rule>>,
    file: PathBuf,
}

impl Streams {
    pub fn open(file: PathBuf) -> io::Result<Self> {
        let mut streams = Streams { rules: BTreeMap::new(), file };
        match std::fs::read_to_string(&streams.file) {
            Ok(text) => {
                for line in text.lines() {
                    if let Some((name, rules)) = decode_stream(&line.split(' ').collect::<Vec<_>>()) {
                        streams.rules.insert(name, rules);
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        Ok(streams)
    }

    pub fn export(&self) -> Vec<String> {
        self.rules.iter().map(|(name, rules)| format!("ST {}", encode_stream(name, rules))).collect()
    }

    pub fn put(&mut self, name: String, rules: Vec<Rule>) -> io::Result<()> {
        self.rules.insert(name, rules);
        self.save()
    }

    pub fn clear(&mut self) -> io::Result<()> {
        self.rules.clear();
        self.save()
    }

    fn save(&self) -> io::Result<()> {
        if self.file.as_os_str().is_empty() {
            return Ok(());
        }
        let tmp = self.file.with_extension("tmp");
        {
            let mut f = std::fs::File::create(&tmp)?;
            for (name, rules) in &self.rules {
                writeln!(f, "{}", encode_stream(name, rules))?;
            }
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.file)
    }
}

/// `<name> [<kind> <base64 pattern>]...`
fn encode_stream(name: &str, rules: &[Rule]) -> String {
    let mut line = name.to_string();
    for rule in rules {
        line.push_str(&format!(" {} {}", rule.kind, b64_encode(rule.pattern.as_bytes())));
    }
    line
}

pub fn decode_stream(words: &[&str]) -> Option<(String, Vec<Rule>)> {
    let (name, rest) = words.split_first()?;
    let rules = rest
        .chunks(2)
        .map(|pair| match pair {
            [kind, pattern] => Some(Rule { kind: kind.to_string(), pattern: String::from_utf8(b64_decode(pattern)?).ok()? }),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    Some((name.to_string(), rules))
}

/// As `RoutingRule` in .NET: without rules everything is taken.
fn takes(rules: &[Rule], topic: &str) -> bool {
    // What a .NET node put straight into a queue before it became portable is not part of any stream.
    !topic.starts_with("$q/") && (rules.is_empty()
        || rules.iter().any(|r| match r.kind.as_str() {
            "fanout" => true,
            "direct" => r.pattern == topic,
            "headers" => crate::exchanges::headers_match(&r.pattern, topic),
            "words" => crate::exchanges::words_match(&r.pattern, topic),
            _ => matches(&r.pattern, topic),
        }))
}

/// The group of a stream in the offsets of the log. `~` is not allowed in a name of the line protocol, so its
/// clients cannot touch these.
pub fn stream_group(stream: &str, group: &str) -> String {
    format!("s~{stream}~{group}")
}

/// Names of streams and of their groups: they make a file name together.
pub fn is_valid_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 100 && name.starts_with(|c: char| c.is_ascii_alphanumeric()) && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// Records of the stream from the committed offset of the group, and the offset after the last one looked at.
pub fn read_stream(state: &State, rules: &[Rule], group: &str, max: usize) -> io::Result<(Vec<macbeth_core::Record>, i64)> {
    let committed = state.groups.lock().unwrap().committed(group)?;
    let log = state.log.lock().unwrap();
    let mut cursor = committed.max(log.start_offset());
    let mut records = Vec::new();
    let mut looked = 0;
    while records.len() < max && looked < MAX_SCAN {
        let batch = log.read(cursor, SCAN)?;
        if batch.is_empty() {
            break;
        }
        looked += batch.len();
        for record in batch {
            cursor = record.offset + 1;
            if takes(rules, &record.envelope.topic) {
                records.push(record);
                if records.len() == max {
                    break;
                }
            }
        }
    }
    Ok((records, cursor))
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Kept {
    pub payload: Vec<u8>,
    pub key: Option<String>,
    pub at_ms: u64,
}

/// Retained messages: the latest message of each topic that asked to be kept.
#[derive(Default)]
pub struct Retained {
    pub map: HashMap<String, Kept>,
    /// Lines in the file, to know when to write it again.
    pub lines: usize,
}

/// The state services of tenants, in memory.
#[derive(Default)]
pub struct Tenants {
    pub presence: HashMap<(String, String), u64>,
    pub dedup: HashMap<(String, String), u64>,
    /// Count and end of the current window.
    pub rates: HashMap<(String, String), (u64, u64)>,
    /// Reported, desired and version.
    pub shadows: HashMap<(String, String), Shadow>,
    /// When set, all of the above is kept there instead, under the keys the .NET server uses, and shared with it.
    pub redis: Option<(String, Option<String>)>,
    writes: u64,
    /// The other choice: PostgreSQL, in the tables of the .NET server. Not both.
    pub postgres: Option<std::sync::Arc<Postgres>>,
}

/// About 30 years: longer times are cut to this, so they cannot overflow a timestamp.
const MAX_MS: u64 = 1_000_000_000_000;
/// Expired rows are removed once every so many writes.
const SWEEP_EVERY: u64 = 1000;

fn ms(ttl: u64) -> i64 {
    ttl.clamp(1, MAX_MS) as i64
}

fn shadow_of(row: &postgres::Row) -> Shadow {
    (row.get(0), row.get(1), row.get::<_, i64>(2).max(0) as u64)
}

/// Reported, desired and version of a device.
pub type Shadow = (Option<String>, Option<String>, u64);

fn key_in_redis(key: &(String, String), kind: &str) -> String {
    format!("macbeth:{}:{kind}:{}", key.0, key.1)
}

fn number(value: Value) -> io::Result<i64> {
    match value {
        Value::Number(n) => Ok(n),
        Value::Text(Some(text)) => String::from_utf8_lossy(&text).parse().map_err(|_| io::Error::other("bad reply from Redis")),
        _ => Err(io::Error::other("bad reply from Redis")),
    }
}

impl Tenants {
    fn sweep(&mut self, db: &Postgres) -> io::Result<()> {
        self.writes += 1;
        if self.writes % SWEEP_EVERY == 0 {
            db.with(|c| c.execute("DELETE FROM macbeth_state WHERE expires_at <= clock_timestamp()", &[]))?;
        }
        Ok(())
    }

    fn connect(&self) -> io::Result<Option<Redis>> {
        self.redis.as_ref().map(|(address, password)| Redis::connect(address, password.as_deref())).transpose()
    }

    fn room<V>(map: &mut HashMap<(String, String), V>, key: &(String, String), dead: impl Fn(&V) -> bool) -> io::Result<()> {
        if map.len() >= MAX_ENTRIES && !map.contains_key(key) {
            map.retain(|_, v| !dead(v));
        }
        if map.len() < MAX_ENTRIES || map.contains_key(key) {
            Ok(())
        } else {
            Err(io::Error::other("too many entries"))
        }
    }

    /// True the first time within the ttl.
    pub fn mark(&mut self, key: (String, String), ttl_ms: u64) -> io::Result<bool> {
        if let Some(db) = self.postgres.clone() {
            let first = db.with(|c| {
                c.query_opt(
                    "INSERT INTO macbeth_state (tenant, kind, name, expires_at) VALUES ($1, 'dedup', $2, clock_timestamp() + $3::bigint * interval '1 millisecond') \
                     ON CONFLICT (tenant, kind, name) DO UPDATE SET expires_at = excluded.expires_at WHERE macbeth_state.expires_at <= clock_timestamp() RETURNING 1",
                    &[&key.0, &key.1, &ms(ttl_ms)],
                )
            })?;
            self.sweep(&db)?;
            return Ok(first.is_some());
        }
        if let Some(mut redis) = self.connect()? {
            let set = redis.call(&["SET", &key_in_redis(&key, "dedup"), "1", "PX", &ttl_ms.max(1).to_string(), "NX"])?;
            return Ok(matches!(set, Value::Text(Some(_))));
        }
        let now = now_ms();
        if self.dedup.get(&key).is_some_and(|until| *until > now) {
            return Ok(false);
        }
        Self::room(&mut self.dedup, &key, |until| *until <= now)?;
        self.dedup.insert(key, now.saturating_add(ttl_ms));
        Ok(true)
    }

    pub fn online(&mut self, key: (String, String), ttl_ms: u64) -> io::Result<()> {
        if let Some(db) = self.postgres.clone() {
            db.with(|c| {
                c.execute(
                    "INSERT INTO macbeth_state (tenant, kind, name, expires_at) VALUES ($1, 'presence', $2, clock_timestamp() + $3::bigint * interval '1 millisecond') \
                     ON CONFLICT (tenant, kind, name) DO UPDATE SET expires_at = excluded.expires_at",
                    &[&key.0, &key.1, &ms(ttl_ms)],
                )
            })?;
            return self.sweep(&db);
        }
        if let Some(mut redis) = self.connect()? {
            redis.call(&["SET", &key_in_redis(&key, "presence"), "1", "PX", &ttl_ms.max(1).to_string()])?;
            return Ok(());
        }
        let now = now_ms();
        Self::room(&mut self.presence, &key, |until| *until <= now)?;
        self.presence.insert(key, now.saturating_add(ttl_ms));
        Ok(())
    }

    pub fn offline(&mut self, key: &(String, String)) -> io::Result<()> {
        if let Some(db) = &self.postgres {
            db.with(|c| c.execute("DELETE FROM macbeth_state WHERE tenant = $1 AND kind = 'presence' AND name = $2", &[&key.0, &key.1]))?;
            return Ok(());
        }
        match self.connect()? {
            Some(mut redis) => {
                redis.call(&["DEL", &key_in_redis(key, "presence")])?;
            }
            None => {
                self.presence.remove(key);
            }
        }
        Ok(())
    }

    pub fn is_online(&self, key: &(String, String)) -> io::Result<bool> {
        if let Some(db) = &self.postgres {
            let found = db.with(|c| c.query_opt("SELECT 1 FROM macbeth_state WHERE tenant = $1 AND kind = 'presence' AND name = $2 AND expires_at > clock_timestamp()", &[&key.0, &key.1]))?;
            return Ok(found.is_some());
        }
        Ok(match self.connect()? {
            Some(mut redis) => number(redis.call(&["EXISTS", &key_in_redis(key, "presence")])?)? > 0,
            None => self.presence.get(key).is_some_and(|until| *until > now_ms()),
        })
    }

    /// Whether the call is allowed and the count in the window.
    pub fn acquire(&mut self, key: (String, String), limit: u64, window_ms: u64) -> io::Result<(bool, u64)> {
        if let Some(db) = self.postgres.clone() {
            let row = db.with(|c| {
                c.query_one(
                    "INSERT INTO macbeth_state (tenant, kind, name, counter, expires_at) VALUES ($1, 'rate', $2, 1, clock_timestamp() + $3::bigint * interval '1 millisecond') \
                     ON CONFLICT (tenant, kind, name) DO UPDATE SET \
                     counter = CASE WHEN macbeth_state.expires_at <= clock_timestamp() THEN 1 ELSE macbeth_state.counter + 1 END, \
                     expires_at = CASE WHEN macbeth_state.expires_at <= clock_timestamp() THEN excluded.expires_at ELSE macbeth_state.expires_at END \
                     RETURNING counter",
                    &[&key.0, &key.1, &ms(window_ms)],
                )
            })?;
            self.sweep(&db)?;
            let count = row.get::<_, i64>(0).max(0) as u64;
            return Ok((count <= limit, count));
        }
        if let Some(mut redis) = self.connect()? {
            let name = key_in_redis(&key, "rate");
            let count = number(redis.call(&["INCR", &name])?)?.max(0) as u64;
            if count == 1 {
                redis.call(&["PEXPIRE", &name, &window_ms.to_string()])?;
            }
            return Ok((count <= limit, count));
        }
        let now = now_ms();
        Self::room(&mut self.rates, &key, |(_, end)| *end <= now)?;
        let entry = self.rates.entry(key).or_insert((0, 0));
        if entry.1 <= now {
            *entry = (0, now.saturating_add(window_ms));
        }
        entry.0 += 1;
        Ok((entry.0 <= limit, entry.0))
    }

    pub fn shadow(&self, key: &(String, String)) -> io::Result<Option<Shadow>> {
        if let Some(db) = &self.postgres {
            return db.with(|c| Ok(c.query_opt("SELECT reported, desired, version FROM macbeth_shadows WHERE tenant = $1 AND device = $2", &[&key.0, &key.1])?.map(|row| shadow_of(&row))));
        }
        let Some(mut redis) = self.connect()? else { return Ok(self.shadows.get(key).cloned()) };
        let Value::List(fields) = redis.call(&["HGETALL", &key_in_redis(key, "shadow")])? else { return Err(io::Error::other("bad reply from Redis")) };
        if fields.is_empty() {
            return Ok(None);
        }
        let mut shadow: Shadow = (None, None, 0);
        for pair in fields.chunks(2) {
            let [Value::Text(Some(name)), Value::Text(Some(value))] = pair else { continue };
            let value = String::from_utf8_lossy(value).into_owned();
            match name.as_slice() {
                b"reported" => shadow.0 = Some(value),
                b"desired" => shadow.1 = Some(value),
                b"version" => shadow.2 = value.parse().unwrap_or(0),
                _ => {}
            }
        }
        Ok(Some(shadow))
    }

    /// Writes the `reported` or the `desired` document and counts the version up.
    pub fn update_shadow(&mut self, key: (String, String), side: &str, document: &str) -> io::Result<Shadow> {
        if let Some(db) = &self.postgres {
            // The column is one of the two names, never the text of a caller.
            let column = if side == "reported" { "reported" } else { "desired" };
            let statement = format!(
                "INSERT INTO macbeth_shadows (tenant, device, {column}, version) VALUES ($1, $2, $3, 1) \
                 ON CONFLICT (tenant, device) DO UPDATE SET {column} = excluded.{column}, version = macbeth_shadows.version + 1 RETURNING reported, desired, version"
            );
            return db.with(|c| Ok(shadow_of(&c.query_one(statement.as_str(), &[&key.0, &key.1, &document])?)));
        }
        if let Some(mut redis) = self.connect()? {
            let name = key_in_redis(&key, "shadow");
            redis.call(&["HSET", &name, side, document])?;
            redis.call(&["HINCRBY", &name, "version", "1"])?;
            return self.shadow(&key)?.ok_or_else(|| io::Error::other("the shadow is gone"));
        }
        Self::room(&mut self.shadows, &key, |_| false)?;
        let entry = self.shadows.entry(key).or_default();
        if side == "reported" {
            entry.0 = Some(document.to_string());
        } else {
            entry.1 = Some(document.to_string());
        }
        entry.2 += 1;
        Ok(entry.clone())
    }
}

/// Applies an operation that the cluster replicates.
pub fn apply(state: &State, operation: &str) -> io::Result<String> {
    let words: Vec<&str> = operation.split(' ').collect();
    let bad = || io::Error::new(io::ErrorKind::InvalidData, "bad administrative entry");
    match words[..] {
        ["retain", at, topic, key, payload] => {
            let text = |part: &str| b64_decode(part).and_then(|t| String::from_utf8(t).ok()).ok_or_else(bad);
            let kept = Kept {
                payload: b64_decode(payload).ok_or_else(bad)?,
                key: if key == "-" { None } else { Some(text(key)?) },
                at_ms: at.parse().map_err(|_| bad())?,
            };
            state.store_retained(&text(topic)?, kept)?;
        }
        ["commit", stream, group, next] => {
            let next = next.parse().map_err(|_| bad())?;
            match state.groups.lock().unwrap().commit(&stream_group(stream, group), next) {
                Err(e) if e.kind() == io::ErrorKind::InvalidInput => return Ok(format!("ERR {e}")),
                done => done?,
            }
        }
        ["acl", ref rest @ ..] => {
            state.apply_acl(crate::acl_changes::decode(rest).ok_or_else(bad)?)?;
        }
        ["stream", ref rest @ ..] => {
            let (name, rules) = decode_stream(rest).ok_or_else(bad)?;
            state.streams.lock().unwrap().put(name, rules)?;
        }
        _ => return Err(bad()),
    }
    Ok("OK".to_string())
}

pub fn is_operation(operation: &str) -> bool {
    ["retain ", "stream ", "commit ", "acl "].iter().any(|kind| operation.starts_with(kind))
}

impl State {
    /// Runs an administrative change: directly, or through the replicated log in a cluster.
    pub fn administer(&self, operation: String) -> io::Result<()> {
        let reply = match self.cluster.get() {
            None => apply(self, &operation)?,
            Some(cluster) if cluster.is_mixed() => return Err(io::Error::other("this needs every .NET node of the cluster to be Portable")),
            Some(cluster) => cluster.execute(format!("AQ {} {operation}", now_ms())).map_err(|e| io::Error::other(e.reply()))?,
        };
        match reply.strip_prefix("ERR ") {
            Some(why) => Err(io::Error::new(io::ErrorKind::InvalidInput, why.trim().to_string())),
            None => Ok(()),
        }
    }

    pub fn commit_stream(&self, stream: &str, group: &str, next: i64) -> io::Result<()> {
        self.administer(format!("commit {stream} {group} {next}"))
    }

    pub fn create_stream(&self, name: &str, rules: &[Rule]) -> io::Result<()> {
        self.administer(format!("stream {}", encode_stream(name, rules)))
    }

    /// Keeps (or forgets, for an empty payload) the retained message of a topic, on every node of a cluster.
    pub fn set_retained(&self, topic: &str, payload: &[u8], key: Option<&str>) -> io::Result<()> {
        let key = key.map_or_else(|| "-".to_string(), |k| b64_encode(k.as_bytes()));
        self.administer(format!("retain {} {} {key} {}", now_ms(), b64_encode(topic.as_bytes()), b64_encode(payload)))
    }

    /// Retained messages whose topic matches the filter, in topic order.
    pub fn retained_for(&self, filter: &str) -> Vec<(String, Kept)> {
        let mut found: Vec<(String, Kept)> = self.retained.lock().unwrap().map.iter().filter(|(t, _)| matches(filter, t)).map(|(t, p)| (t.clone(), p.clone())).collect();
        found.sort_by(|a, b| a.0.cmp(&b.0));
        found
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Groups, Log, DEFAULT_SEGMENT_BYTES};

    fn state(name: &str) -> State {
        let dir = std::env::temp_dir().join(format!("macbeth-admin-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let log = Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap();
        State::new(log, Groups::open(dir.join("data.groups")).unwrap())
    }

    #[test]
    fn a_snapshot_carries_streams_their_offsets_and_retained_messages() {
        let first = state("from");
        first.create_stream("orders", &[Rule { kind: "topic".into(), pattern: "shop/#".into() }]).unwrap();
        first.commit_stream("orders", "g", 0).unwrap();
        first.set_retained("shop/a b", b"kept", Some("key 1")).unwrap();
        let rule = macbeth_core::acl::Rule { user: "a b".into(), action: macbeth_core::acl::Action::Publish, filter: "secret/#".into(), allow: false };
        first.change_acl(crate::acl_changes::Change { add: true, rule }).unwrap();
        let lines = crate::snapshot::export(&first).unwrap();

        let second = state("to");
        second.set_retained("old", b"gone after the snapshot", None).unwrap();
        second.create_stream("old", &[]).unwrap();
        crate::snapshot::load(&second, &lines).unwrap();

        assert_eq!(second.streams.lock().unwrap().rules, first.streams.lock().unwrap().rules);
        assert_eq!(second.retained_for("#"), first.retained_for("#"));
        assert_eq!(second.acl.read().unwrap().rules(), first.acl.read().unwrap().rules());
        assert_eq!(second.acl.read().unwrap().rules().len(), 1);
        assert_eq!(second.groups.lock().unwrap().list().unwrap(), vec![stream_group("orders", "g")]);
    }
}
