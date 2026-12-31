//! MACBETH server (Rust), Linux and Windows. Standard library only.
//!
//! Text protocol, one command per line, one TCP connection per client:
//!   PUB <topic> <base64 payload>          -> OK <offset>
//!   READ <from offset> <max records>       -> one line per record: <offset> <timestamp ms> <topic> <base64 payload>, then END
//!   PING                                   -> PONG
//!   QCREATE <queue> <max deliveries> <lease ms> -> OK | ERR ...
//!   QPUB <queue> <topic> <base64 payload> [priority 0-9]  -> OK <offset>
//!   QDEQ <queue> <max> [wait ms]           -> one line per lease: L <token> <offset> <attempt> <topic> <base64 payload>, then END
//!                                             (with a wait, answers as soon as there is something, or after it)
//!   QACK <queue> <token>                   -> OK 1 | OK 0 (unknown or expired lease)
//!   QNACK <queue> <token> <delay ms>       -> OK 1 | OK 0
//!   QSTATS <queue>                         -> STATS ready=<n> delayed=<n> leased=<n> dead=<n>
//!   QREPLAY <queue> <max>                  -> OK <count>
//!   COMPACT                                -> OK <bytes before> <bytes after>
//!   RETAIN BYTES <n> | RETAIN AGE <ms>     -> OK <segments removed>  (deletes whole old segments)
//! Queues are kept in memory: they are lost when the server stops. The message log is durable.
//! Usage: macbeth-server [--data DIR] [--port PORT] [--bind ADDR]

use macbeth_core::{is_valid_topic_name, Envelope};
use macbeth_log::groups::{is_valid_group, Groups};
use macbeth_log::partitioned::PartitionedTopic;
use macbeth_log::{Log, DEFAULT_SEGMENT_BYTES};
use macbeth_core::queue::{QueueEvent, QueueOptions, WorkQueue};
mod mqtt;
mod mqtt_tls;
mod tls_auto;
mod mqtt_props;
mod amqp;
mod http;
mod http_admin;
mod accounts;
mod acl_changes;
mod line_users;
mod pg;
mod setup;
mod platform;
mod web;
mod history;
mod json;
mod exchanges;
mod partitions;
mod txn;
mod cluster;
mod retention;
mod snapshot;
mod metrics;
mod services;
mod admin;
use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::thread;

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn b64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity((data.len() + 2) / 3 * 4);
    for chunk in data.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(B64[((n >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn b64_decode(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = 0u32;
    let mut bits = 0;
    for c in text.bytes().filter(|&c| c != b'=') {
        let v = B64.iter().position(|&x| x == c)? as u32;
        buf = (buf << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
            buf &= (1 << bits) - 1;
        }
    }
    Some(out)
}

/// Default for `--max-connections`: each connection uses one or two threads.
const DEFAULT_MAX_CONNECTIONS: usize = 1024;

/// One place among the allowed connections; returned when dropped.
pub struct Slot(Arc<std::sync::atomic::AtomicUsize>);

impl Slot {
    pub fn take(open: &Arc<std::sync::atomic::AtomicUsize>, limit: usize) -> Option<Self> {
        use std::sync::atomic::Ordering;
        if open.fetch_add(1, Ordering::SeqCst) >= limit {
            open.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(Self(Arc::clone(open)))
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Shared server state: the durable message log and the in-memory work queues.
pub struct State {
    pub log: Mutex<Log>,
    pub queues: Mutex<HashMap<String, WorkQueue>>,
    pub groups: Mutex<Groups>,
    /// Directory of the queue journals (`<name>.qjournal`). Empty means queues are not durable (used by tests).
    pub queues_dir: std::path::PathBuf,
    /// Largest number of open connections per listener.
    pub max_connections: usize,
    /// Largest number of MQTT persistent sessions kept.
    pub max_sessions: usize,
    /// Force each write to disk before acknowledging it (`--no-fsync` turns it off).
    pub fsync: bool,
    /// Group commit: every record below this offset is on disk. Locked by the publisher that flushes.
    pub durable: Mutex<i64>,
    /// Token a line-protocol client must send with AUTH. None means no authentication.
    pub line_token: Option<String>,
    /// TLS for the line protocol.
    pub line_tls: Option<Arc<rustls::ServerConfig>>,
    /// Users who LOGIN on the line protocol and are held to the ACL.
    pub line_users: line_users::LineUsers,
    /// Deduplication keys and presence entries (in memory).
    pub services: Mutex<services::Services>,
    /// Dead-letter exchange: queue name -> topic. A message that dies in the queue is also appended to that topic.
    pub dead_letter_topics: Mutex<HashMap<String, String>>,
    /// File where MQTT retained messages are kept (`topic<TAB>base64`, last line per topic wins). Empty means in memory only.
    pub retained_file: std::path::PathBuf,
    /// File where MQTT persistent sessions are kept (subscriptions and queued messages). Empty means in memory only.
    pub sessions_file: std::path::PathBuf,
    /// A kept MQTT session whose client stays away this long is forgotten; 0 keeps it.
    pub session_expiry_ms: u64,
    /// Partitioned topics, opened on first use, and the directory that holds them. Empty means not enabled.
    pub partitioned: Mutex<HashMap<String, Arc<Mutex<PartitionedTopic>>>>,
    pub partitioned_dir: std::path::PathBuf,
    pub exchanges: Mutex<exchanges::Exchanges>,
    pub transactions: Mutex<txn::Coordinator>,
    /// Told about every message a line-protocol client publishes, so that MQTT subscribers receive it.
    listeners: Mutex<Vec<Listener>>,
    /// Set in cluster mode: the main log is then written only through the replicated log.
    pub cluster: std::sync::OnceLock<Arc<cluster::Cluster>>,
    /// Dead-letter copies published while the queues were locked, to be offered to the queue rules afterwards.
    pub to_feed: Mutex<Vec<Envelope>>,
    pub acl: std::sync::RwLock<macbeth_core::acl::Acl>,
    pub retained: Mutex<admin::Retained>,
    pub streams: Mutex<admin::Streams>,
    pub tenants: Mutex<admin::Tenants>,
    /// The locks of a cluster without a database: part of the replicated state.
    pub replicated_locks: Mutex<admin::LockTable>,
    /// Callers waiting for a lock: the last ticket given and the line of each lock.
    pub lock_queue: Mutex<(u64, HashMap<(String, String), std::collections::VecDeque<u64>>)>,
    pub acl_changes: Mutex<acl_changes::Changes>,
    /// How the message logs roll and how long they keep records.
    pub retention: retention::Retention,
    /// The samples behind the charts of the administration pages.
    pub history: Mutex<std::collections::VecDeque<String>>,
    /// MQTT clients connected now.
    pub mqtt_connected: std::sync::atomic::AtomicUsize,
}

type Listener = Box<dyn Fn(&str, &[u8], u8, &[u8]) + Send + Sync>;

impl State {
    pub fn new(log: Log, groups: Groups) -> Self {
        Self { log: Mutex::new(log), queues: Mutex::new(HashMap::new()), groups: Mutex::new(groups), queues_dir: std::path::PathBuf::new(), max_connections: DEFAULT_MAX_CONNECTIONS, max_sessions: 10_000, partitioned: Mutex::new(HashMap::new()), partitioned_dir: std::path::PathBuf::new(), exchanges: Mutex::new(exchanges::Exchanges::default()), fsync: true, durable: Mutex::new(0), line_token: None, line_tls: None, line_users: Default::default(), services: Mutex::new(services::Services::default()), dead_letter_topics: Mutex::new(HashMap::new()), retained_file: std::path::PathBuf::new(), sessions_file: std::path::PathBuf::new(), session_expiry_ms: 0, transactions: Mutex::new(txn::Coordinator::default()), listeners: Mutex::new(Vec::new()), cluster: std::sync::OnceLock::new(), to_feed: Mutex::new(Vec::new()), acl: std::sync::RwLock::new(macbeth_core::acl::Acl::new(true)), retained: Mutex::default(), streams: Mutex::default(), tenants: Mutex::default(), replicated_locks: Mutex::default(), lock_queue: Mutex::default(), acl_changes: Mutex::default(), retention: retention::Retention::default(), history: Mutex::default(), mqtt_connected: std::sync::atomic::AtomicUsize::new(0) }
    }

    /// Appends to the log, on disk when `fsync` is set, and returns the offset.
    pub fn append(&self, envelope: &Envelope) -> io::Result<i64> {
        let offset = self.log.lock().unwrap().append(envelope)?;
        if self.fsync {
            self.wait_durable(offset)?;
        }
        Ok(offset)
    }

    /// Copies a message published to the log into the queues whose rules (made over HTTP) take its topic, once each.
    /// Not to be called while the queues are locked.
    pub fn feed(&self, envelope: &Envelope) -> io::Result<()> {
        let queues: std::collections::BTreeSet<String> = {
            let exchanges = self.exchanges.lock().unwrap();
            http::RULES.iter().filter_map(|rule| exchanges.route(rule.0, &envelope.topic)).flatten().collect()
        };
        for queue in queues {
            enqueue(self, &queue, &envelope.topic, &envelope.payload, 0, envelope.key.as_deref())?;
        }
        Ok(())
    }

    fn feed_pending(&self) -> io::Result<()> {
        let waiting = std::mem::take(&mut *self.to_feed.lock().unwrap());
        waiting.iter().try_for_each(|envelope| at_time(envelope.timestamp_ms as u64, || self.feed(envelope)))
    }

    /// The last argument is what travels with an MQTT 5 message, empty for all others.
    pub fn on_publish(&self, listener: impl Fn(&str, &[u8], u8, &[u8]) + Send + Sync + 'static) {
        self.listeners.lock().unwrap().push(Box::new(listener));
    }

    pub fn notify(&self, topic: &str, payload: &[u8], qos: u8) {
        self.notify_with(topic, payload, qos, &[]);
    }

    pub fn notify_with(&self, topic: &str, payload: &[u8], qos: u8, properties: &[u8]) {
        for listener in self.listeners.lock().unwrap().iter() {
            listener(topic, payload, qos, properties);
        }
    }

    /// Returns when the record at `offset` is on disk. Publishers that arrive while a flush is running are covered
    /// together by the next one. The log is not locked during the flush, so they can keep appending.
    fn wait_durable(&self, offset: i64) -> io::Result<()> {
        let mut durable = self.durable.lock().unwrap();
        if *durable > offset {
            return Ok(());
        }
        let (end, file) = {
            let mut log = self.log.lock().unwrap();
            (log.next_offset(), log.sync_handle()?)
        };
        file.sync_data()?;
        *durable = end;
        Ok(())
    }

    /// Keeps MQTT persistent sessions in `path` so they survive a restart.
    pub fn with_sessions_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.sessions_file = path.into();
        self
    }

    /// Keeps MQTT retained messages in `path` so they survive a restart.
    pub fn with_retained_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.retained_file = path.into();
        let map = mqtt::load_retained(&self.retained_file);
        *self.retained.get_mut().unwrap() = admin::Retained { lines: map.len(), map };
        self
    }

    /// Makes queues durable: their state is journaled in `dir` and restored by `restore_queues`.
    pub fn with_queues_dir(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.queues_dir = dir.into();
        self
    }

    fn journal(&self, name: &str) -> Option<std::path::PathBuf> {
        // In a cluster the replicated log is the journal.
        if self.queues_dir.as_os_str().is_empty() || self.cluster.get().is_some() {
            None
        } else {
            Some(self.queues_dir.join(format!("{name}.qjournal")))
        }
    }
}

/// Appends one line to a queue journal and syncs it before the caller replies OK.
fn journal_line(path: &std::path::Path, line: &str) -> io::Result<()> {
    use std::fs::OpenOptions;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut f = OpenOptions::new().create(true).append(true).open(path)?;
    writeln!(f, "{line}")?;
    f.sync_all()
}

/// Journals the dead-letter transitions that the queue made since the last call: `X <offset>` when a message
/// became dead, `R <offset>` when it went back to ready. Called after every command that can change them.
fn persist_events(state: &State, name: &str, q: &mut WorkQueue) -> io::Result<()> {
    let events = q.take_events();
    let dead_letter_topic = state.dead_letter_topics.lock().unwrap().get(name).cloned();
    let path = state.journal(name);
    let journal = |line: String| path.as_ref().map_or(Ok(()), |path| journal_line(path, &line));
    for event in events {
        match event {
            QueueEvent::Dead(offset) => {
                // Dead-letter exchange: publish to the log first, then journal the death, so a crash cannot lose it.
                if let (Some(topic), Some((_, payload))) = (dead_letter_topic.as_ref(), q.dead_message(offset)) {
                    let copy = Envelope::new(topic, payload.clone(), now_ms() as i64);
                    state.append(&copy)?;
                    state.notify(topic, &payload, 2);
                    state.to_feed.lock().unwrap().push(copy);
                }
                journal(format!("X {offset}"))?
            }
            QueueEvent::Revived(offset) => journal(format!("R {offset}"))?,
            QueueEvent::Delayed(offset, visible_at) => journal(format!("T {offset} {visible_at}"))?,
            QueueEvent::Promoted(offset) => journal(format!("U {offset}"))?,
            QueueEvent::Attempt(offset, attempt) => journal(format!("L {offset} {attempt}"))?,
        }
    }
    Ok(())
}

/// Rebuilds every queue from its journal: created queues, messages that were enqueued and not acknowledged.
/// Messages that were in flight when the server stopped become ready again (their attempt count starts over).
pub fn restore_queues(state: &State) -> io::Result<usize> {
    if state.queues_dir.as_os_str().is_empty() || !state.queues_dir.exists() {
        return Ok(0);
    }
    let mut restored = 0;
    for entry in std::fs::read_dir(&state.queues_dir)? {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()).and_then(|n| n.strip_suffix(".qjournal")).map(str::to_owned) else { continue };
        let text = std::fs::read_to_string(&path)?;
        let mut options: Option<QueueOptions> = None;
        let mut pending: std::collections::BTreeMap<u64, (u8, String, Vec<u8>)> = std::collections::BTreeMap::new();
        let mut dead: std::collections::BTreeMap<u64, (u8, String, Vec<u8>)> = std::collections::BTreeMap::new();
        let mut delayed_at: std::collections::BTreeMap<u64, u64> = std::collections::BTreeMap::new();
        let mut attempts: std::collections::HashMap<u64, u32> = std::collections::HashMap::new();
        let mut max_offset: Option<u64> = None;
        let (mut ttl, mut max_length, mut reject) = (None, None, false);
        let mut enqueued_at: std::collections::HashMap<u64, u64> = std::collections::HashMap::new();
        let mut client_data = None;
        let mut keys: std::collections::HashMap<u64, String> = std::collections::HashMap::new();
        for line in text.lines() {
            let f: Vec<&str> = line.split(' ').collect();
            match f.as_slice() {
                ["Q", max, lease] => {
                    if let (Ok(max_deliveries), Ok(lease_ms)) = (max.parse(), lease.parse()) {
                        options = Some(QueueOptions { max_deliveries, lease_ms });
                        state.dead_letter_topics.lock().unwrap().remove(&name);
                    }
                }
                ["Q", max, lease, dlx] => {
                    if let (Ok(max_deliveries), Ok(lease_ms)) = (max.parse(), lease.parse()) {
                        options = Some(QueueOptions { max_deliveries, lease_ms });
                        state.dead_letter_topics.lock().unwrap().insert(name.clone(), dlx.to_string());
                    }
                }
                ["O", t, n] => {
                    ttl = t.parse::<u64>().ok();
                    (max_length, reject) = parse_length(n);
                }
                ["D", data] => client_data = b64_decode(data).and_then(|d| String::from_utf8(d).ok()),
                ["E", offset, prio, topic, b64, ref at @ ..] => {
                    if let (Ok(offset), Some(Ok(at))) = (offset.parse::<u64>(), at.first().map(|a| a.parse::<u64>())) {
                        enqueued_at.insert(offset, at);
                        if let Some(key) = f.get(6).and_then(|k| b64_decode(k)).and_then(|k| String::from_utf8(k).ok()) {
                            keys.insert(offset, key);
                        }
                    }
                    if let (Ok(offset), Ok(prio), Some(payload)) = (offset.parse::<u64>(), prio.parse::<u8>(), b64_decode(b64)) {
                        pending.insert(offset, (prio, topic_from_journal(topic), payload));
                        max_offset = Some(max_offset.map_or(offset, |m| m.max(offset)));
                    }
                }
                ["A", offset] => {
                    if let Ok(offset) = offset.parse::<u64>() {
                        pending.remove(&offset);
                        dead.remove(&offset);
                        delayed_at.remove(&offset);
                    }
                }
                ["T", offset, at] => {
                    if let (Ok(offset), Ok(at)) = (offset.parse::<u64>(), at.parse::<u64>()) {
                        if pending.contains_key(&offset) {
                            delayed_at.insert(offset, at);
                        }
                    }
                }
                ["U", offset] => {
                    if let Ok(offset) = offset.parse::<u64>() {
                        delayed_at.remove(&offset);
                    }
                }
                ["L", offset, attempt] => {
                    if let (Ok(offset), Ok(attempt)) = (offset.parse::<u64>(), attempt.parse::<u32>()) {
                        attempts.insert(offset, attempt);
                    }
                }
                ["X", offset] => {
                    if let Some(entry) = offset.parse::<u64>().ok().and_then(|o| pending.remove(&o).map(|e| (o, e))) {
                        delayed_at.remove(&entry.0);
                        dead.insert(entry.0, entry.1);
                    }
                }
                ["R", offset] => {
                    if let Some(entry) = offset.parse::<u64>().ok().and_then(|o| dead.remove(&o).map(|e| (o, e))) {
                        attempts.remove(&entry.0); // a replayed message starts a fresh delivery count
                        pending.insert(entry.0, entry.1);
                    }
                }
                _ => {}
            }
        }
        let Some(options) = options else { continue };
        let Ok(mut queue) = WorkQueue::new(options) else { continue };
        if let Some(m) = max_offset {
            queue.ensure_next_offset(m + 1);
        }
        queue.set_ttl(ttl);
        queue.set_max_length(max_length);
        queue.set_reject_when_full(reject);
        queue.set_client_data(client_data);
        for (offset, (prio, topic, payload)) in pending {
            if let Some(&at) = enqueued_at.get(&offset) {
                queue.restore_enqueued_at(offset, at);
            }
            match delayed_at.get(&offset) {
                Some(&at) => queue.restore_delayed(offset, &topic, &payload, prio, at),
                None => queue.enqueue_restored(offset, &topic, &payload, prio),
            }
            if let Some(&attempt) = attempts.get(&offset) {
                queue.restore_attempts(offset, attempt);
            }
            restored += 1;
        }
        for (offset, (prio, topic, payload)) in dead {
            queue.restore_dead(offset, &topic, &payload, prio);
        }
        for (offset, key) in keys {
            queue.restore_key(offset, &key);
        }
        state.queues.lock().unwrap().insert(name, queue);
    }
    Ok(restored)
}

thread_local! {
    /// Set while a replicated command is applied: every node must see the time the leader chose.
    static CLOCK: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Runs `run` with `now_ms` answering `ms`.
fn at_time<T>(ms: u64, run: impl FnOnce() -> T) -> T {
    CLOCK.with(|c| c.set(Some(ms)));
    let result = run();
    CLOCK.with(|c| c.set(None));
    result
}

fn now_ms() -> u64 {
    if let Some(ms) = CLOCK.with(std::cell::Cell::get) {
        return ms;
    }
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Queue names: 1 to 64 letters, digits, '-', '_' or '.'.
fn is_valid_queue_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
}

/// A topic as one word of a journal line: one with spaces (or that starts with `=`) is written `=<base64>`.
fn journal_topic(topic: &str) -> String {
    if topic.starts_with('=') || topic.contains(char::is_whitespace) {
        format!("={}", b64_encode(topic.as_bytes()))
    } else {
        topic.to_string()
    }
}

fn topic_from_journal(word: &str) -> String {
    word.strip_prefix('=').and_then(b64_decode).and_then(|t| String::from_utf8(t).ok()).unwrap_or_else(|| word.to_string())
}

/// Adds a message to a queue and its journal. None when the queue does not exist.
/// A length limit as journals, snapshots and operations write it: `!n` refuses when full, `n` drops the oldest.
pub(crate) fn length_field(max_length: Option<usize>, reject: bool) -> String {
    max_length.map_or_else(|| "-".to_string(), |n| format!("{}{n}", if reject { "!" } else { "" }))
}

pub(crate) fn parse_length(field: &str) -> (Option<usize>, bool) {
    let digits = field.strip_prefix('!');
    let max_length = digits.unwrap_or(field).parse::<usize>().ok();
    (max_length, digits.is_some() && max_length.is_some())
}

fn enqueue(state: &State, name: &str, topic: &str, payload: &[u8], priority: u8, key: Option<&str>) -> io::Result<Option<u64>> {
    let mut queues = state.queues.lock().unwrap();
    let Some(queue) = queues.get_mut(name) else { return Ok(None) };
    let at = now_ms();
    let offset = queue.enqueue_keyed(at, topic, payload, priority, key);
    if let Some(path) = state.journal(name) {
        let key = key.map_or_else(String::new, |k| format!(" {}", b64_encode(k.as_bytes())));
        journal_line(&path, &format!("E {offset} {priority} {} {} {at}{key}", journal_topic(topic), b64_encode(payload)))?;
    }
    persist_events(state, name, queue)?; // a full queue dead-letters its oldest
    Ok(Some(offset))
}

fn handle(line: &str, state: &State, out: &mut impl Write) -> io::Result<()> {
    let mut parts = line.splitn(4, ' ');
    let command = parts.next().unwrap_or("").to_ascii_uppercase();
    if exchanges::is_command(&command) {
        return exchanges::handle(line, state, out);
    }
    if partitions::is_command(&command) {
        return partitions::handle(line, state, out);
    }
    match command.as_str() {
        "PING" => writeln!(out, "PONG"),
        "LOCK" | "UNLOCK" => admin::lock_command(line, state, out),
        "PUB" => {
            let topic = parts.next().unwrap_or("");
            let payload = parts.next().and_then(b64_decode);
            match payload {
                Some(p) if is_valid_topic_name(topic) => {
                    let ts = now_ms() as i64;
                    let envelope = Envelope::new(topic, p, ts);
                    let offset = state.append(&envelope)?;
                    state.notify(&envelope.topic, &envelope.payload, 2);
                    state.feed(&envelope)?;
                    writeln!(out, "OK {offset}")
                }
                _ => writeln!(out, "ERR bad topic or payload"),
            }
        }
        "READ" => {
            let first = parts.next().unwrap_or("");
            // READ AT <timestamp ms> <max>: starts at the first record written at or after that time.
            let from: i64 = if first.eq_ignore_ascii_case("AT") {
                let ts: Option<i64> = parts.next().and_then(|s| s.trim().parse().ok());
                let Some(ts) = ts else { return writeln!(out, "ERR usage: READ AT <timestamp ms> <max>") };
                match state.log.lock().unwrap().first_offset_at_or_after(ts)? {
                    Some(offset) => offset,
                    None => return writeln!(out, "END"),
                }
            } else {
                first.parse().unwrap_or(0)
            };
            let max: usize = parts.next().and_then(|s| s.trim().parse().ok()).unwrap_or(100).min(10_000);
            let records = state.log.lock().unwrap().read(from, max)?;
            for r in records {
                writeln!(out, "{} {} {} {}", r.offset, r.envelope.timestamp_ms, r.envelope.topic, b64_encode(&r.envelope.payload))?;
            }
            writeln!(out, "END")
        }
        "QCREATE" | "QSET" => {
            let change = command == "QSET";
            let name = parts.next().unwrap_or("");
            let max = parts.next().and_then(|s| s.trim().parse::<u32>().ok());
            // The last field holds "<lease ms> [dead-letter topic]": split it here, the command split stops at four fields.
            let mut tail = parts.next().unwrap_or("").split_whitespace();
            let lease = tail.next().and_then(|s| s.parse::<u64>().ok());
            // Then, in any order: a dead-letter topic, `ttl=<ms>`, `max=<messages>`.
            let (mut dlx, mut ttl, mut max_length, mut dlx_ok) = (None, None, None, true);
            let mut reject = false;
            for field in tail {
                if let Some(value) = field.strip_prefix("ttl=") {
                    ttl = value.parse::<u64>().ok().filter(|t| *t > 0);
                    dlx_ok &= ttl.is_some();
                } else if let Some(value) = field.strip_prefix("max=") {
                    max_length = value.parse::<usize>().ok().filter(|n| *n > 0);
                    dlx_ok &= max_length.is_some();
                } else if field == "overflow=reject" || field == "overflow=drop" {
                    reject = field == "overflow=reject";
                } else {
                    dlx_ok &= dlx.is_none() && is_valid_topic_name(field);
                    dlx = Some(field.to_owned());
                }
            }
            dlx_ok &= !reject || max_length.is_some();
            match (is_valid_queue_name(name), max, lease) {
                (true, Some(max_deliveries), Some(lease_ms)) if dlx_ok && change => {
                    let mut queues = state.queues.lock().unwrap();
                    let Some(queue) = queues.get_mut(name) else { return writeln!(out, "ERR no such queue") };
                    if WorkQueue::new(QueueOptions { max_deliveries, lease_ms }).is_err() {
                        return writeln!(out, "ERR invalid queue options");
                    }
                    if let Some(path) = state.journal(name) {
                        let line = match &dlx {
                            Some(t) => format!("Q {max_deliveries} {lease_ms} {t}"),
                            None => format!("Q {max_deliveries} {lease_ms}"),
                        };
                        journal_line(&path, &line)?;
                        let ttl_field = ttl.map_or_else(|| "-".to_string(), |v| v.to_string());
                        journal_line(&path, &format!("O {ttl_field} {}", length_field(max_length, reject)))?;
                    }
                    match dlx {
                        Some(t) => state.dead_letter_topics.lock().unwrap().insert(name.to_string(), t),
                        None => state.dead_letter_topics.lock().unwrap().remove(name),
                    };
                    queue.set_options(QueueOptions { max_deliveries, lease_ms });
                    queue.set_ttl(ttl);
                    queue.set_max_length(max_length);
                    queue.set_reject_when_full(reject);
                    queue.apply_length();
                    persist_events(state, name, queue)?;
                    writeln!(out, "OK")
                }
                (true, Some(max_deliveries), Some(lease_ms)) if dlx_ok => {
                    let mut queues = state.queues.lock().unwrap();
                    if queues.contains_key(name) {
                        writeln!(out, "OK exists")
                    } else if queues.keys().any(|q| q.eq_ignore_ascii_case(name)) {
                        writeln!(out, "ERR a queue with the same name in different case exists")
                    } else {
                        match WorkQueue::new(QueueOptions { max_deliveries, lease_ms }) {
                            Ok(mut q) => {
                                q.set_ttl(ttl);
                                q.set_max_length(max_length);
                                q.set_reject_when_full(reject);
                                if let Some(path) = state.journal(name) {
                                    let line = match &dlx {
                                        Some(t) => format!("Q {max_deliveries} {lease_ms} {t}"),
                                        None => format!("Q {max_deliveries} {lease_ms}"),
                                    };
                                    journal_line(&path, &line)?;
                                    if ttl.is_some() || max_length.is_some() {
                                        let field = |v: Option<u64>| v.map_or_else(|| "-".to_string(), |v| v.to_string());
                                        journal_line(&path, &format!("O {} {}", field(ttl), length_field(max_length, reject)))?;
                                    }
                                }
                                if let Some(t) = dlx {
                                    state.dead_letter_topics.lock().unwrap().insert(name.to_string(), t);
                                }
                                queues.insert(name.to_string(), q);
                                writeln!(out, "OK created")
                            }
                            Err(_) => writeln!(out, "ERR invalid queue options"),
                        }
                    }
                }
                _ => writeln!(out, "ERR usage: {command} <queue> <max deliveries> <lease ms> [dead-letter topic] [ttl=<ms>] [max=<messages>] [overflow=drop|reject]"),
            }
        }
        "QPUB" => {
            let name = parts.next().unwrap_or("");
            let topic = parts.next().unwrap_or("");
            let rest = parts.next().unwrap_or("");
            let mut fields = rest.split_whitespace();
            let payload = fields.next().and_then(b64_decode);
            let priority: u8 = match fields.next() {
                Some(text) => match text.parse::<u8>() {
                    Ok(p) if p <= 9 => p,
                    _ => return writeln!(out, "ERR bad priority"),
                },
                None => 0,
            };
            match (payload, is_valid_topic_name(topic)) {
                (Some(_), true) if state.queues.lock().unwrap().get(name).is_some_and(|q| q.is_full()) => writeln!(out, "ERR queue full"),
                (Some(p), true) => match enqueue(state, name, topic, &p, priority, None)? {
                    Some(offset) => writeln!(out, "OK {offset}"),
                    None => writeln!(out, "ERR no such queue"),
                },
                _ => writeln!(out, "ERR bad topic or payload"),
            }
        }
        "QDEQ" => {
            let name = parts.next().unwrap_or("");
            let max = parts.next().and_then(|s| s.trim().parse::<usize>().ok()).unwrap_or(1).min(1000);
            // QDEQ <queue> <max> [wait ms] [lease ms]
            let lease_ms = parts.next().map(str::trim).and_then(|rest| rest.split_whitespace().nth(1)).and_then(|s| s.parse::<u64>().ok()).filter(|ms| *ms > 0);
            let mut queues = state.queues.lock().unwrap();
            match queues.get_mut(name) {
                Some(q) => {
                    let lease_ms = lease_ms.unwrap_or(q.options().lease_ms);
                    let leases = q.dequeue_for(now_ms(), max, lease_ms);
                    persist_events(&state, name, q)?;
                    for lease in leases {
                        writeln!(out, "L {} {} {} {} {}", lease.token, lease.message.offset, lease.attempt, lease.message.topic, b64_encode(macbeth_core::queue::body_of(&lease.message.payload)))?;
                    }
                    writeln!(out, "END")
                }
                None => writeln!(out, "ERR no such queue"),
            }
        }
        "QACK" => {
            let name = parts.next().unwrap_or("");
            let token = parts.next().unwrap_or("");
            let mut queues = state.queues.lock().unwrap();
            match queues.get_mut(name) {
                Some(q) => {
                    let offset = q.lease_offset(token);
                    let ok = q.ack(token);
                    if let (true, Some(offset), Some(path)) = (ok, offset, state.journal(name)) {
                        journal_line(&path, &format!("A {offset}"))?;
                    }
                    writeln!(out, "OK {}", if ok { 1 } else { 0 })
                }
                None => writeln!(out, "ERR no such queue"),
            }
        }
        "QNACK" => {
            let name = parts.next().unwrap_or("");
            let token = parts.next().unwrap_or("");
            let delay = parts.next().and_then(|s| s.trim().parse::<u64>().ok()).unwrap_or(0);
            let mut queues = state.queues.lock().unwrap();
            match queues.get_mut(name) {
                Some(q) => {
                    let ok = q.nack(now_ms(), token, delay);
                    persist_events(&state, name, q)?;
                    writeln!(out, "OK {}", if ok { 1 } else { 0 })
                }
                None => writeln!(out, "ERR no such queue"),
            }
        }
        "QSTATS" => {
            let name = parts.next().unwrap_or("");
            let queues = state.queues.lock().unwrap();
            match queues.get(name) {
                Some(q) => {
                    let s = q.stats();
                    writeln!(out, "STATS ready={} delayed={} leased={} dead={}", s.ready, s.delayed, s.leased, s.dead)
                }
                None => writeln!(out, "ERR no such queue"),
            }
        }
        "GREAD" => {
            let group = parts.next().unwrap_or("");
            let max: usize = parts.next().and_then(|s| s.trim().parse().ok()).unwrap_or(100).min(10_000);
            if !is_valid_group(group) {
                return writeln!(out, "ERR bad group name");
            }
            let groups = state.groups.lock().unwrap();
            let from = groups.committed(group)?;
            let records = state.log.lock().unwrap().read(from, max)?;
            for r in records {
                writeln!(out, "{} {} {} {}", r.offset, r.envelope.timestamp_ms, r.envelope.topic, b64_encode(&r.envelope.payload))?;
            }
            writeln!(out, "END")
        }
        "GCOMMIT" => {
            let group = parts.next().unwrap_or("");
            let next: Option<i64> = parts.next().and_then(|s| s.trim().parse().ok());
            match next {
                Some(next) if is_valid_group(group) && next >= 0 => {
                    let log_next = state.log.lock().unwrap().next_offset();
                    if next > log_next {
                        return writeln!(out, "ERR offset beyond the end of the log");
                    }
                    match state.groups.lock().unwrap().commit(group, next) {
                        Ok(()) => writeln!(out, "OK {next}"),
                        Err(e) if e.kind() == io::ErrorKind::InvalidInput => writeln!(out, "ERR {e}"),
                        Err(e) => Err(e),
                    }
                }
                _ => writeln!(out, "ERR bad group or offset"),
            }
        }
        "RETAIN" => {
            let kind = parts.next().unwrap_or("").to_ascii_uppercase();
            let value: Option<u64> = parts.next().and_then(|s| s.trim().parse().ok());
            let mut log = state.log.lock().unwrap();
            match (kind.as_str(), value) {
                ("BYTES", Some(n)) => writeln!(out, "OK {}", log.retain_bytes(n)? + state.each_partitioned(|t| t.retain_bytes(n))?),
                ("AGE", Some(ms)) => {
                    let now = now_ms() as i64;
                    writeln!(out, "OK {}", log.retain_age(now, ms as i64)? + state.each_partitioned(|t| t.retain_age(now, ms as i64))?)
                }
                _ => writeln!(out, "ERR usage: RETAIN BYTES <n> | RETAIN AGE <ms>"),
            }
        }
        "DEDUP" => {
            // DEDUP <key> <ttl ms> -> OK 1 (first time, recorded) | OK 0 (duplicate within the ttl)
            let key = parts.next().unwrap_or("");
            let ttl: Option<u64> = parts.next().and_then(|s| s.trim().parse().ok());
            match (is_valid_queue_name(key), ttl) {
                (true, Some(ttl_ms)) => {
                    let fresh = state.services.lock().unwrap().dedup(key, ttl_ms, now_ms());
                    writeln!(out, "OK {}", fresh as u8)
                }
                _ => writeln!(out, "ERR usage: DEDUP <key> <ttl ms>"),
            }
        }
        "PRESENCE" => {
            // PRESENCE SET <id> <ttl ms> <base64> | GET <id> | LIST | CLEAR <id>
            let sub = parts.next().unwrap_or("").to_ascii_uppercase();
            let now = now_ms();
            match sub.as_str() {
                "SET" => {
                    let id = parts.next().unwrap_or("");
                    let rest = parts.next().unwrap_or("");
                    let mut fields = rest.split_whitespace();
                    let ttl: Option<u64> = fields.next().and_then(|s| s.parse().ok());
                    let payload = fields.next().and_then(b64_decode);
                    match (is_valid_queue_name(id), ttl, payload) {
                        (true, Some(ttl_ms), Some(p)) => {
                            state.services.lock().unwrap().set_presence(id, ttl_ms, p, now);
                            writeln!(out, "OK")
                        }
                        _ => writeln!(out, "ERR usage: PRESENCE SET <id> <ttl ms> <base64>"),
                    }
                }
                "GET" => {
                    let id = parts.next().unwrap_or("");
                    match state.services.lock().unwrap().presence(id, now) {
                        Some(p) => writeln!(out, "PRESENT {}", b64_encode(p)),
                        None => writeln!(out, "ABSENT"),
                    }
                }
                "LIST" => {
                    for (id, p) in state.services.lock().unwrap().presence_list(now) {
                        writeln!(out, "P {id} {}", b64_encode(&p))?;
                    }
                    writeln!(out, "END")
                }
                "CLEAR" => {
                    let id = parts.next().unwrap_or("");
                    let existed = state.services.lock().unwrap().clear_presence(id);
                    writeln!(out, "OK {}", existed as u8)
                }
                _ => writeln!(out, "ERR usage: PRESENCE SET|GET|LIST|CLEAR"),
            }
        }
        "COMPACT" => {
            // Key compaction on the live log: keeps the latest record of each key and drops tombstoned keys. Offsets are kept.
            let mut log = state.log.lock().unwrap();
            let before = log.total_bytes()?;
            log.compact_in_place()?;
            let after = log.total_bytes()?;
            writeln!(out, "OK {before} {after}")
        }
        "GLAG" => {
            let group = parts.next().unwrap_or("");
            if !is_valid_group(group) {
                return writeln!(out, "ERR bad group name");
            }
            let committed = state.groups.lock().unwrap().committed(group)?;
            let log = state.log.lock().unwrap();
            writeln!(out, "LAG {}", (log.next_offset() - committed.max(log.start_offset())).max(0))
        }
        "GROUPS" => {
            let names = state.groups.lock().unwrap().list()?;
            // Those of the streams of the HTTP API are not of the line protocol.
            for name in names.into_iter().filter(|n| !n.contains('~')) {
                writeln!(out, "GROUP {name}")?;
            }
            writeln!(out, "END")
        }
        "QREPLAY" => {
            let name = parts.next().unwrap_or("");
            let max = parts.next().and_then(|s| s.trim().parse::<usize>().ok()).unwrap_or(1000);
            let mut queues = state.queues.lock().unwrap();
            match queues.get_mut(name) {
                Some(q) => {
                    let n = q.replay_dead_letters(max);
                    persist_events(&state, name, q)?;
                    writeln!(out, "OK {n}")
                }
                None => writeln!(out, "ERR no such queue"),
            }
        }
        _ => writeln!(out, "ERR unknown command"),
    }
}

/// Longest line accepted on the line protocol (a payload of about 1.5 MiB in base64).
const MAX_LINE: u64 = 2 * 1024 * 1024;
/// Time allowed for the TLS handshake and AUTH when either is configured.
const AUTH_TIMEOUT: Duration = Duration::from_secs(10);

/// Lines of at most `MAX_LINE` bytes. A longer line is an error, so it never grows in memory without limit.
struct LimitedLines<R: BufRead> {
    reader: R,
}

impl<R: BufRead> Iterator for LimitedLines<R> {
    type Item = io::Result<String>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut line = Vec::new();
        match (&mut self.reader).take(MAX_LINE + 1).read_until(b'\n', &mut line) {
            Ok(0) => None,
            Ok(n) if n as u64 > MAX_LINE => Some(Err(io::Error::new(io::ErrorKind::InvalidData, "line too long"))),
            Ok(_) => {
                if line.last() == Some(&b'\n') {
                    line.pop();
                }
                Some(String::from_utf8(line).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)))
            }
            Err(e) => Some(Err(e)),
        }
    }
}

/// Write half of a TLS connection.
struct TlsWriter(Arc<mqtt_tls::Link>);

impl Write for TlsWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write_plain(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn serve(stream: TcpStream, state: Arc<State>) {
    let address = stream.peer_addr().map_or(std::net::IpAddr::from([0, 0, 0, 0]), |a| a.ip());
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
    let (reader, write_half): (mqtt::ConnReader, Box<dyn Write>) = match state.line_tls.clone() {
        None => {
            let Ok(read_half) = stream.try_clone() else { return };
            (mqtt::ConnReader::Plain(read_half), Box::new(stream))
        }
        Some(config) => {
            let Ok(read_socket) = stream.try_clone() else { return };
            let Ok(link) = mqtt_tls::Link::new(config, stream) else { return };
            let link = Arc::new(link);
            (mqtt::ConnReader::Tls(mqtt_tls::LinkReader::new(Arc::clone(&link), read_socket)), Box::new(TlsWriter(link)))
        }
    };
    let authenticates = state.line_token.is_some() || !state.line_users.hashes.is_empty();
    let guarded = authenticates || state.line_tls.is_some();
    reader.set_timeout(guarded.then_some(AUTH_TIMEOUT));
    let mut writer = io::BufWriter::new(write_half);
    let mut lines = LimitedLines { reader: BufReader::new(reader) };
    let mut user: Option<String> = None;
    if authenticates {
        // The first line must be AUTH <token> or LOGIN <user> <password>; anything else ends the connection.
        let Some(Ok(line)) = lines.next() else { return };
        let sent = line.trim_end().strip_prefix("AUTH ").unwrap_or("");
        if line.starts_with("LOGIN ") {
            user = state.line_users.login(&line, address, now_ms());
        }
        let accepted = user.is_some() || state.line_token.as_deref().is_some_and(|token| macbeth_core::password::equal_ct(sent.as_bytes(), token.as_bytes()));
        let reply = if accepted { "OK" } else { "ERR authentication required" };
        if writeln!(writer, "{reply}").is_err() || writer.flush().is_err() || !accepted {
            return;
        }
    }
    if guarded {
        lines.reader.get_ref().set_timeout(None);
    }
    // Per-connection rate limit, set with RATE <per second> <burst>. Over the limit the server waits instead of refusing.
    let mut limiter: Option<macbeth_core::resilience::RateLimiter> = None;
    let mut transaction: Option<txn::Transaction> = None;
    while let Some(line) = lines.next() {
        let Ok(line) = line else { break };
        let line = line.trim_end().to_string();
        let mut head = line.split(' ');
        if head.next().is_some_and(|w| w.eq_ignore_ascii_case("RATE")) {
            let reply = match (head.next().unwrap_or(""), head.next().and_then(|b| b.parse::<u32>().ok())) {
                (w, _) if w.eq_ignore_ascii_case("OFF") => {
                    limiter = None;
                    "OK off".to_string()
                }
                (per, Some(burst)) => match per.parse::<f64>().ok().and_then(|p| macbeth_core::resilience::RateLimiter::new(p, burst, now_ms())) {
                    Some(l) => {
                        limiter = Some(l);
                        format!("OK {per} {burst}")
                    }
                    None => "ERR usage: RATE <per second> <burst> | RATE OFF".to_string(),
                },
                _ => "ERR usage: RATE <per second> <burst> | RATE OFF".to_string(),
            };
            if writeln!(writer, "{reply}").is_err() || writer.flush().is_err() {
                break;
            }
            continue;
        }
        if let Some(l) = limiter.as_mut() {
            // try_acquire takes the token; wait_time only says how long to sleep before trying again.
            while !l.try_acquire(now_ms()) {
                let wait = l.wait_time(now_ms()).max(std::time::Duration::from_millis(1));
                thread::sleep(wait);
            }
        }
        if let Some(user) = user.as_deref() {
            match line_users::answer(&state, user, &line, &mut writer) {
                Ok(false) => {}
                Ok(true) if writer.flush().is_ok() => continue,
                _ => break,
            }
        }
        // BULK reads its payload lines from the same connection, so it is handled here rather than in `handle`.
        let mut words = line.split(' ');
        if state.cluster.get().is_none() && words.next().is_some_and(|w| w.eq_ignore_ascii_case("BULK")) {
            let topic = words.next().unwrap_or("");
            match words.next().and_then(|c| c.parse::<usize>().ok()) {
                Some(count) if count <= MAX_BULK => {
                    if bulk_publish(&mut lines, topic, count, &state, &mut writer).is_err() || writer.flush().is_err() {
                        break;
                    }
                }
                _ => {
                    if writeln!(writer, "ERR usage: BULK <topic> <count (max {MAX_BULK})>").is_err() || writer.flush().is_err() {
                        break;
                    }
                }
            }
            continue;
        }
        if run_line(&state, &line, &mut transaction, &mut writer).is_err() || writer.flush().is_err() {
            break;
        }
    }
}

/// Runs one command as a connection of the line protocol would (not `BULK`, which reads more lines).
pub(crate) fn run_line(state: &State, line: &str, transaction: &mut Option<txn::Transaction>, out: &mut impl Write) -> io::Result<()> {
    // Long polling happens before the command runs (and before it is replicated, in a cluster).
    if state.cluster.get().is_none_or(|c| c.is_leader()) {
        wait_for_work(line, state);
    }
    // In cluster mode, what changes the data goes through the replicated log.
    if let Some(cluster) = state.cluster.get() {
        if replicated(cluster, line, state, transaction, out)? {
            return Ok(());
        }
    }
    if line.split_whitespace().next().is_some_and(txn::is_command) {
        txn::handle(line, state, transaction, out)?;
    } else {
        handle(line, state, out)?;
    }
    state.feed_pending()
}

/// Longest wait a QDEQ or PPOLL may ask for.
const MAX_WAIT_MS: u64 = 30_000;

/// `QDEQ <queue> <max> <wait ms>` and `PPOLL <topic> <group> <member> <generation> <max> <wait ms>` hold the
/// connection until there is something to take, or the time passes.
fn wait_for_work(line: &str, state: &State) {
    let words: Vec<&str> = line.split_whitespace().collect();
    let wait = |i: usize| words.get(i).and_then(|w| w.parse::<u64>().ok()).unwrap_or(0).min(MAX_WAIT_MS);
    let command = words.first().map_or(String::new(), |w| w.to_ascii_uppercase());
    let (wait_ms, ready): (u64, Box<dyn Fn() -> bool + '_>) = match (command.as_str(), words.len()) {
        ("QDEQ", 4 | 5) => (wait(3), Box::new(|| state.queues.lock().unwrap().get(words[1]).is_none_or(|q| q.has_due(now_ms())))),
        ("PPOLL", 7) => {
            let (Ok(Some(topic)), Ok(generation)) = (state.partitioned(words[1]), words[4].parse::<u64>()) else { return };
            (wait(6), Box::new(move || topic.lock().unwrap().has_records(words[2], words[3], generation)))
        }
        _ => return,
    };
    let (started, wait) = (std::time::Instant::now(), Duration::from_millis(wait_ms));
    while !ready() && started.elapsed() < wait {
        thread::sleep(Duration::from_millis(10));
    }
}

/// Handles a line of a cluster node. False when it can be served from this node as it is.
fn replicated(
    cluster: &cluster::Cluster,
    line: &str,
    state: &State,
    transaction: &mut Option<txn::Transaction>,
    out: &mut impl Write,
) -> io::Result<bool> {
    let words: Vec<&str> = line.split_whitespace().collect();
    let command = words.first().copied().unwrap_or("").to_ascii_uppercase();
    let execute = |entry: String, out: &mut dyn Write| match cluster.execute(entry) {
        Ok(reply) => writeln!(out, "{}", reply.trim_end()),
        Err(e) => writeln!(out, "{}", e.reply()),
    };
    match command.as_str() {
        "PING" | "READ" | "QSTATS" | "GREAD" | "GLAG" | "GROUPS" | "PLAG" | "LOCK" | "UNLOCK" => return Ok(false),
        "CLUSTER" => match words.get(1..).unwrap_or_default() {
            [] => writeln!(out, "OK {}", cluster.status())?,
            [what] if what.eq_ignore_ascii_case("MEMBERS") => writeln!(out, "OK {}", cluster.members().join(","))?,
            [what, node, address] if what.eq_ignore_ascii_case("ADD") => match cluster.add_node(node, address) {
                Ok(()) => writeln!(out, "OK")?,
                Err(e) => writeln!(out, "{}", e.reply())?,
            },
            [what, node] if what.eq_ignore_ascii_case("REMOVE") => match cluster.remove_node(node) {
                Ok(()) => writeln!(out, "OK")?,
                Err(e) => writeln!(out, "{}", e.reply())?,
            },
            [what, topic] if what.eq_ignore_ascii_case("PARTITIONS") => match state.partitioned(topic)? {
                Some(found) => {
                    let count = found.lock().unwrap().partition_count();
                    let leaders: Vec<String> = (0..count).map(|p| cluster.partition_leader(topic, p).unwrap_or_else(|| "-".to_string())).collect();
                    writeln!(out, "OK {}", leaders.join(","))?;
                }
                None => writeln!(out, "ERR no such topic")?,
            },
            _ => writeln!(out, "ERR usage: CLUSTER [MEMBERS | ADD <node> <host:port> | REMOVE <node> | PARTITIONS <topic>]")?,
        },
        "PUB" => match (words.get(1), words.get(2).and_then(|p| b64_decode(p))) {
            (Some(topic), Some(payload)) if is_valid_topic_name(topic) => {
                match cluster.publish(&Envelope::new(*topic, payload, now_ms() as i64), 2) {
                    Ok(offset) => writeln!(out, "OK {offset}")?,
                    Err(e) => writeln!(out, "{}", e.reply())?,
                }
            }
            _ => writeln!(out, "ERR bad topic or payload")?,
        },
        "QCREATE" | "QSET" | "QPUB" | "QDEQ" | "QACK" | "QNACK" | "QREPLAY" | "XDECLARE" | "XBIND" | "XUNBIND" | "XPUB" => {
            if cluster.is_mixed() {
                writeln!(out, "ERR queues and exchanges need every .NET node of the cluster to be Portable")?;
            } else {
                execute(format!("RS {} {line}", now_ms()), out)?;
            }
        }
        "GCOMMIT" => execute(format!("RS {} {line}", now_ms()), out)?,
        "PCREATE" => match (words.get(1), words.get(2).and_then(|n| n.parse::<u32>().ok())) {
            (Some(topic), Some(partitions)) if macbeth_log::partitioned::is_valid_name(topic) => execute(format!("PC {topic} {partitions}"), out)?,
            _ => writeln!(out, "ERR usage: PCREATE <topic> <partitions>")?,
        },
        "PPUB" => {
            let key = match words.get(2) {
                Some(&"-") => Some("-".to_string()),
                Some(text) => b64_decode(text).map(|k| format!("={}", b64_encode(&k))),
                None => None,
            };
            let producer = match words.len() {
                4 => Some(("-", 0)),
                6 => words[5].parse::<u64>().ok().filter(|_| macbeth_log::partitioned::is_valid_name(words[4])).map(|s| (words[4], s)),
                _ => None,
            };
            match (words.get(1), key, words.get(3).and_then(|p| b64_decode(p)), producer) {
                (Some(topic), Some(key), Some(payload), Some((id, sequence))) if macbeth_log::partitioned::is_valid_name(topic) && cluster.partition_groups() > 0 => {
                    let Some(found) = state.partitioned(topic)? else {
                        writeln!(out, "ERR no such topic")?;
                        return Ok(true);
                    };
                    let partitions = found.lock().unwrap().partition_count();
                    let mut envelope = Envelope::new(*topic, payload, now_ms() as i64);
                    envelope.key = key.strip_prefix('=').and_then(b64_decode).and_then(|k| String::from_utf8(k).ok());
                    match cluster.publish_partitioned(&envelope, partitions, (id != "-").then_some((id, sequence))) {
                        Ok(reply) => writeln!(out, "{}", reply.trim_end())?,
                        Err(e) => writeln!(out, "{}", e.reply())?,
                    }
                }
                (Some(topic), Some(key), Some(payload), Some((id, sequence))) if macbeth_log::partitioned::is_valid_name(topic) => {
                    execute(format!("PP {id} {sequence} {} {} {key} {}", now_ms(), b64_encode(topic.as_bytes()), b64_encode(&payload)), out)?;
                }
                _ => writeln!(out, "ERR usage")?,
            }
        }
        "PGROW" => match (words.get(1), words.get(2).and_then(|n| n.parse::<u32>().ok())) {
            (Some(topic), Some(partitions)) if macbeth_log::partitioned::is_valid_name(topic) => execute(format!("PG {topic} {partitions}"), out)?,
            _ => writeln!(out, "ERR usage: PGROW <topic> <partitions>")?,
        },
        // Membership is the leader's alone; the offsets it accepts are replicated.
        "PJOIN" | "PBEAT" | "PLEAVE" | "PPOLL" => {
            if cluster.is_leader() {
                return Ok(false);
            }
            writeln!(out, "{}", cluster.not_leader().reply())?;
        }
        "PCOMMIT" => match txn::check_offset(state, &words)? {
            Ok(operation) if cluster.is_leader() => match cluster.execute(format!("TX - 0 {operation}")) {
                Ok(reply) if reply.starts_with("OK") => writeln!(out, "OK")?,
                Ok(reply) => writeln!(out, "{}", reply.trim_end())?,
                Err(e) => writeln!(out, "{}", e.reply())?,
            },
            _ if !cluster.is_leader() => writeln!(out, "{}", cluster.not_leader().reply())?,
            Err(why) => writeln!(out, "ERR {why}")?,
            Ok(_) => unreachable!("covered by the first arm"),
        },
        "TCOMMIT" => txn::commit_replicated(cluster, &words, state, transaction, out)?,
        "TBEGIN" | "TPUB" | "TPPUB" | "TOFFSET" | "TABORT" => return Ok(false),
        _ => writeln!(out, "ERR not available in cluster mode")?,
    }
    Ok(true)
}

/// Largest number of payload lines accepted by one BULK command.
const MAX_BULK: usize = 10_000_000;

/// Publishes `count` payload lines (base64, one per line) to `topic` and reports progress every 1000 lines.
/// Every one of the `count` lines is consumed, also the invalid ones, so the connection stays in step.
/// Reply: `READY`, then `PROGRESS <done>` lines, then `OK <stored> <rejected> <first offset> <last offset>` (offsets -1 when none stored).
fn bulk_publish(lines: &mut impl Iterator<Item = io::Result<String>>, topic: &str, count: usize, state: &State, out: &mut impl Write) -> io::Result<()> {
    if !is_valid_topic_name(topic) {
        for _ in 0..count {
            if lines.next().is_none() {
                break;
            }
        }
        return writeln!(out, "ERR bad topic");
    }
    writeln!(out, "READY")?;
    out.flush()?;
    let (mut stored, mut rejected) = (0u64, 0u64);
    let (mut first, mut last): (i64, i64) = (-1, -1);
    for i in 0..count {
        let Some(line) = lines.next() else { break };
        match b64_decode(line?.trim()) {
            Some(payload) => {
                let envelope = Envelope::new(topic, payload, now_ms() as i64);
                let offset = state.log.lock().unwrap().append(&envelope)?;
                state.notify(&envelope.topic, &envelope.payload, 2);
                state.feed(&envelope)?;
                if first < 0 {
                    first = offset;
                }
                last = offset;
                stored += 1;
            }
            None => rejected += 1,
        }
        if (i + 1) % 1000 == 0 {
            if state.fsync {
                state.log.lock().unwrap().sync()?;
            }
            writeln!(out, "PROGRESS {}", i + 1)?;
            out.flush()?;
        }
    }
    if state.fsync {
        state.log.lock().unwrap().sync()?;
    }
    writeln!(out, "OK {stored} {rejected} {first} {last}")
}

fn hash_password(input: &mut impl io::BufRead, output: &mut impl io::Write, scram: bool) -> io::Result<()> {
    let mut password = String::new();
    input.read_line(&mut password)?;
    let password = password.trim_end_matches(['\r', '\n']);
    if password.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "--hash-password reads the password from standard input"));
    }
    let mut salt = [0u8; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut salt).map_err(|_| io::Error::other("no random numbers"))?;
    writeln!(output, "{}", macbeth_core::password::hash(password, &salt, scram))
}

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let arg = |name: &str, default: &str| -> String {
        args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).cloned().unwrap_or_else(|| default.to_string())
    };
    let data = arg("--data", "./data");
    let bind = arg("--bind", "127.0.0.1");
    let port = arg("--port", "1884");

    let value = |name: &str| args.iter().position(|a| a == name).and_then(|i| args.get(i + 1));
    let flag = |name: &str| args.iter().any(|a| a == name);
    let setup_file: std::path::PathBuf = value("--setup-file").map_or_else(|| format!("{data}.setup.json").into(), Into::into);
    let postgres_ca = value("--postgres-ca").map(std::fs::read).transpose()?;
    // First-run wizard: choose the database, then start without --setup.
    if flag("--setup") {
        return setup::wizard(&mut io::stdin().lock(), &mut io::stdout(), &setup_file, postgres_ca.as_deref());
    }
    // Changing the master key, with the servers stopped: every stored value is encrypted again.
    if let Some(new_key_file) = value("--rotate-master-key") {
        let secrets = match value("--secrets-redis") {
            Some(address) => {
                let password = value("--secrets-redis-password-file").map(std::fs::read_to_string).transpose()?.map(|p| p.trim().to_string());
                Some(accounts::Store::Redis { address: address.to_string(), password })
            }
            None => match value("--secrets-postgres-file") {
                Some(path) => Some(accounts::Store::Postgres(pg::Postgres::open(&std::fs::read_to_string(path)?, postgres_ca.as_deref())?)),
                None => None,
            },
        };
        let old_key = value("--master-key-file").map(std::fs::read_to_string).transpose()?;
        return setup::rotate(&mut io::stdout(), &setup_file, secrets, old_key, new_key_file.as_ref(), postgres_ca.as_deref());
    }
    // A line for a users file, from a password on standard input (not on the command line, where others see it).
    if flag("--hash-password") {
        return hash_password(&mut io::stdin().lock(), &mut io::stdout(), flag("--scram"));
    }
    // A cluster node rebuilds its data from the replicated log.
    let clustered = value("--cluster-id").is_some();
    if clustered {
        cluster::reset_derived(&data)?;
    }
    let groups_dir = format!("{data}.groups");
    let queues_dir = format!("{data}.queues");
    let number = |name: &str, default: u64| -> io::Result<u64> {
        value(name).map_or(Ok(default), |v| v.parse().map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, format!("{name} takes a number"))))
    };
    let positive = |n: u64, unit: u64| (n > 0).then(|| n.saturating_mul(unit));
    let retention = retention::Retention {
        max_age_ms: positive(number("--retention-days", 0)?, 86_400_000).map(|ms| ms as i64),
        max_bytes: positive(number("--retention-megabytes", 0)?, 1 << 20),
        segment_bytes: positive(number("--segment-megabytes", 0)?, 1 << 20),
        segment_age_ms: positive(number("--segment-hours", 24)?, 3_600_000).map(|ms| ms as i64),
    };
    let check_seconds = number("--retention-check-seconds", 600)?.max(1);
    // Compaction of the main log by key, on a schedule. Off unless asked: it removes records.
    let compaction_seconds = number("--compaction-interval-seconds", 0)?;
    if clustered && compaction_seconds > 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "--compaction-interval-seconds: compaction is off in cluster mode"));
    }
    let mut log = Log::open(&data, retention.segment_bytes.unwrap_or(DEFAULT_SEGMENT_BYTES))?;
    log.set_segment_max_age(retention.segment_age_ms);
    let streams = admin::Streams::open(format!("{data}.streams").into())?;
    let mut server = State::new(log, Groups::open(&groups_dir)?)
        .with_queues_dir(&queues_dir)
        .with_retained_file(format!("{data}.retained"))
        .with_sessions_file(format!("{data}.sessions"));
    server.session_expiry_ms = value("--mqtt-session-expiry-hours").and_then(|v| v.parse::<u64>().ok()).map_or(0, |h| h.saturating_mul(3_600_000));
    // The replicated log is flushed; what is derived from it need not be.
    server.fsync = !flag("--no-fsync") && !clustered;
    server.retention = retention;
    server.partitioned_dir = format!("{data}.partitioned").into();
    server.streams = Mutex::new(streams);
    server.acl_changes = Mutex::new(acl_changes::Changes::open(format!("{data}.acl").into())?);
    server.set_acl_base(macbeth_core::acl::Acl::new(true));
    server.open_transactions(format!("{data}.transaction").into())?;
    server.exchanges = Mutex::new(exchanges::Exchanges::open(format!("{data}.exchanges").into())?);
    if let Some(limit) = value("--max-connections") {
        server.max_connections = limit.parse().map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "--max-connections takes a number"))?;
    }
    // Token of the line protocol: from a file, or from the MACBETH_TOKEN environment variable (never from the command line).
    server.line_token = match value("--token-file") {
        Some(path) => Some(std::fs::read_to_string(path)?.trim().to_string()),
        None => std::env::var("MACBETH_TOKEN").ok().map(|t| t.trim().to_string()),
    };
    if server.line_token.as_deref().is_some_and(|t| t.len() < 16) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "the token must have at least 16 characters"));
    }
    server.line_tls = match (value("--tls-cert"), value("--tls-key")) {
        (Some(cert), Some(key)) => {
            let client_ca = value("--client-ca").map(std::fs::read).transpose()?;
            Some(mqtt_tls::load_config_with_client_ca(&std::fs::read(cert)?, &std::fs::read(key)?, client_ca.as_deref())?)
        }
        (None, None) => None,
        _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, "--tls-cert and --tls-key must be given together")),
    };
    // Users of the line protocol (LOGIN), in the format of the MQTT users file; their rights come from the ACL.
    if let Some(path) = value("--line-users") {
        server.line_users = line_users::LineUsers::new(mqtt::load_users(&std::fs::read_to_string(path)?)?);
        if let Some(path) = value("--mqtt-acl") {
            let acl = macbeth_core::acl::Acl::parse(&std::fs::read_to_string(path)?).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            server.set_acl_base(acl);
        }
    }
    // Open access stays on this machine unless it is asked for explicitly.
    let loopback = bind == "localhost" || bind.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback());
    if !loopback && !flag("--allow-anonymous") {
        let line_open = server.line_token.is_none() && server.line_users.hashes.is_empty() && value("--client-ca").is_none();
        let mqtt_open = arg("--mqtt-port", "1883") != "0" && value("--mqtt-users").is_none() && value("--mqtt-client-ca").is_none();
        if line_open || mqtt_open {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "refusing to listen on the network without authentication: use --token-file (line protocol) and --mqtt-users (MQTT), or --allow-anonymous",
            ));
        }
    }
    let state = Arc::new(server);
    let restored = restore_queues(&state)?;
    println!("restored {restored} queued message(s) from {queues_dir}");
    if let Some(id) = value("--cluster-id") {
        let bad = |text: &str| io::Error::new(io::ErrorKind::InvalidInput, text.to_string());
        let peers = args
            .iter()
            .enumerate()
            .filter(|(_, a)| *a == "--cluster-peer")
            .map(|(i, _)| args.get(i + 1).and_then(|p| p.split_once('=')).map(|(id, at)| (id.to_string(), at.to_string())))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| bad("--cluster-peer takes <node>=<host:port>"))?;
        let token = match value("--cluster-token-file") {
            Some(path) => std::fs::read_to_string(path)?.trim().to_string(),
            None => std::env::var("MACBETH_CLUSTER_TOKEN").unwrap_or_default(),
        };
        let pem = |name: &str| value(name).map(std::fs::read).transpose();
        let tls = match pem("--cluster-tls-ca")? {
            None => None,
            Some(ca) => {
                let (Some(cert), Some(key)) = (pem("--cluster-tls-cert")?, pem("--cluster-tls-key")?) else {
                    return Err(bad("--cluster-tls-ca needs --cluster-tls-cert and --cluster-tls-key"));
                };
                let client_cert = pem("--cluster-tls-client-cert")?.unwrap_or_else(|| cert.clone());
                let client_key = pem("--cluster-tls-client-key")?.unwrap_or_else(|| key.clone());
                Some(cluster::Tls::from_pem(&ca, (&cert, &key), (&client_cert, &client_key))?)
            }
        };
        let listen = value("--cluster-listen").ok_or_else(|| bad("--cluster-id needs --cluster-listen <host:port>"))?;
        let listener = TcpListener::bind(&listen)?;
        // Longer on slow or busy machines: fewer elections for nothing, a slower failover.
        let election_ms = number("--cluster-election-ms", 600)?.clamp(150, 60_000);
        let snapshot_every = match value("--cluster-snapshot-entries") {
            Some(entries) => entries.parse().map_err(|_| bad("--cluster-snapshot-entries takes a number"))?,
            None => cluster::SNAPSHOT_EVERY,
        };
        let join = flag("--cluster-join");
        let partition_groups = number("--cluster-partition-groups", 0)? as usize;
        if partition_groups > cluster::MAX_PARTITION_GROUPS {
            return Err(bad("--cluster-partition-groups takes 0 to 64"));
        }
        let groups = (0..partition_groups).map(|g| cluster::group_state(&data, g, retention)).collect::<io::Result<Vec<_>>>()?;
        cluster::Cluster::start(&state, cluster::Config { id: id.clone(), peers, token, tls, snapshot_every, election_ms, join, groups }, std::path::Path::new(&format!("{data}.raft")), listener)?;
        println!("cluster node {id} listening on {listen}");
    }
    if retention.max_age_ms.is_some() || retention.max_bytes.is_some() {
        let state = Arc::clone(&state);
        thread::spawn(move || loop {
            thread::sleep(std::time::Duration::from_secs(check_seconds));
            if let Err(e) = state.apply_retention() {
                eprintln!("retention: {e}");
            }
        });
    }
    if compaction_seconds > 0 {
        let state = Arc::clone(&state);
        thread::spawn(move || loop {
            thread::sleep(std::time::Duration::from_secs(compaction_seconds));
            if let Err(e) = state.log.lock().unwrap().compact_in_place() {
                eprintln!("compaction: {e}");
            }
        });
    }
    let mqtt_port = arg("--mqtt-port", "1883");
    if mqtt_port != "0" {
        let mqtt_listener = TcpListener::bind(format!("{bind}:{mqtt_port}"))?;
        let users = match args.iter().position(|a| a == "--mqtt-users").and_then(|i| args.get(i + 1)) {
            Some(path) => {
                let loaded = mqtt::load_users(&std::fs::read_to_string(path)?)?;
                println!("MQTT authentication on: {} user(s) from {path}", loaded.len());
                Some(loaded)
            }
            None => {
                println!("MQTT authentication off: anonymous clients accepted (use --mqtt-users <file>)");
                None
            }
        };
        println!("MQTT 3.1.1 listening on {bind}:{mqtt_port}");
        let mqtt_state = Arc::clone(&state);
        let tls = match (
            args.iter().position(|a| a == "--mqtt-tls-cert").and_then(|i| args.get(i + 1)),
            args.iter().position(|a| a == "--mqtt-tls-key").and_then(|i| args.get(i + 1)),
        ) {
            (Some(cert), Some(key)) => {
                println!("MQTT TLS on (certificate {cert})");
                let client_ca = match args.iter().position(|a| a == "--mqtt-client-ca").and_then(|i| args.get(i + 1)) {
                    Some(path) => {
                        println!("MQTT client certificates required (CA {path})");
                        Some(std::fs::read(path)?)
                    }
                    None => None,
                };
                Some(mqtt_tls::load_config_with_client_ca(&std::fs::read(cert)?, &std::fs::read(key)?, client_ca.as_deref())?)
            }
            (None, None) => None,
            _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, "--mqtt-tls-cert and --mqtt-tls-key must be given together")),
        };
        let acl = match args.iter().position(|a| a == "--mqtt-acl").and_then(|i| args.get(i + 1)) {
            Some(path) => {
                println!("MQTT topic ACL from {path}");
                Some(macbeth_core::acl::Acl::parse(&std::fs::read_to_string(path)?).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?)
            }
            None => None,
        };
        thread::spawn(move || mqtt::serve(mqtt_listener, mqtt_state, users, tls, acl));
    }
    if let Some(amqp_port) = value("--amqp-port") {
        let bad = |text: &str| io::Error::new(io::ErrorKind::InvalidInput, text.to_string());
        let peers: std::collections::HashMap<String, String> = args
            .windows(2)
            .filter(|w| w[0] == "--amqp-peer")
            .map(|w| w[1].split_once('=').map(|(n, a)| (n.to_string(), a.to_string())).ok_or_else(|| bad("--amqp-peer takes <node>=<host:port>")))
            .collect::<io::Result<_>>()?;
        let users = value("--amqp-users").map(|path| mqtt::load_users(&std::fs::read_to_string(path)?)).transpose()?;
        if !loopback && users.is_none() && !flag("--allow-anonymous") {
            return Err(bad("refusing to listen on the network without authentication: use --amqp-users <file>, or --allow-anonymous"));
        }
        let tls = match (value("--amqp-tls-cert"), value("--amqp-tls-key")) {
            (Some(cert), Some(key)) => Some(mqtt_tls::load_config_with_client_ca(&std::fs::read(cert)?, &std::fs::read(key)?, None)?),
            (None, None) => None,
            _ => return Err(bad("--amqp-tls-cert and --amqp-tls-key must be given together")),
        };
        let amqp = amqp::Amqp::open(Arc::clone(&state), users, tls, peers)?;
        let listener = TcpListener::bind(format!("{bind}:{amqp_port}"))?;
        println!("AMQP 0-9-1 listening on {bind}:{amqp_port}");
        thread::spawn(move || amqp.serve(listener));
    }
    if let Some(http_port) = value("--http-port") {
        let bad = |text: &str| io::Error::new(io::ErrorKind::InvalidInput, text.to_string());
        let read_key = |name: &str| -> io::Result<Option<String>> {
            let key = value(name).map(std::fs::read_to_string).transpose()?.map(|k| k.trim().to_string());
            if key.as_deref().is_some_and(|k| k.len() < 16) {
                return Err(bad("an API key has at least 16 characters"));
            }
            Ok(key)
        };
        let master_key = match value("--master-key-file") {
            Some(path) => Some(std::fs::read_to_string(path)?),
            None => setup::master_key(&setup_file)?,
        };
        // The database: what the command line says, else what the setup wizard saved, else memory.
        let chosen = setup::load(&setup_file, master_key.as_deref())?;
        let password_of = |name: &str| -> io::Result<Option<String>> { Ok(value(name).map(std::fs::read_to_string).transpose()?.map(|p| p.trim().to_string())) };
        let postgres_of = |name: &str| -> io::Result<Option<Arc<pg::Postgres>>> {
            value(name).map(|path| pg::Postgres::open(&std::fs::read_to_string(path)?, postgres_ca.as_deref())).transpose()
        };
        for (redis, postgres) in [("--secrets-redis", "--secrets-postgres-file"), ("--state-redis", "--state-postgres-file")] {
            if value(redis).is_some() && value(postgres).is_some() {
                return Err(bad(&format!("choose one database: {redis} or {postgres}")));
            }
        }
        let store = if let Some(address) = value("--secrets-redis") {
            accounts::Store::Redis { address: address.to_string(), password: password_of("--secrets-redis-password-file")? }
        } else if let Some(db) = postgres_of("--secrets-postgres-file")? {
            accounts::Store::Postgres(db)
        } else if let Some(chosen) = &chosen {
            chosen.store(postgres_ca.as_deref())?
        } else {
            accounts::Store::Memory(Mutex::default())
        };
        if matches!(store, accounts::Store::Memory(_)) {
            println!("accounts and secrets are in memory: run --setup, or give --secrets-postgres-file or --secrets-redis, to keep them");
        }
        {
            let mut tenants = state.tenants.lock().unwrap();
            if let Some(address) = value("--state-redis") {
                tenants.redis = Some((address.to_string(), password_of("--state-redis-password-file")?));
            } else if let Some(db) = postgres_of("--state-postgres-file")? {
                tenants.postgres = Some(db);
            } else {
                match &store {
                    // Without its own option the state follows the database of the setup.
                    accounts::Store::Redis { address, password } if chosen.is_some() && value("--secrets-redis").is_none() => tenants.redis = Some((address.clone(), password.clone())),
                    accounts::Store::Postgres(db) if chosen.is_some() && value("--secrets-postgres-file").is_none() => tenants.postgres = Some(Arc::clone(db)),
                    _ => {}
                }
            }
        }
        let accounts = accounts::Accounts::open(store, master_key.as_deref())?;
        let keys = http::Keys { admin: read_key("--api-key-file")?, reader: read_key("--api-reader-key-file")?, setup_admin: chosen.map(|c| c.admin_key_hash), accounts };
        if keys.admin.is_none() && keys.reader.is_some() {
            return Err(bad("--api-reader-key-file needs --api-key-file"));
        }
        // Also on this machine: a web page open in a browser can send requests to it.
        if keys.admin.is_none() && keys.setup_admin.is_none() && !flag("--allow-anonymous") {
            return Err(bad("the HTTP API needs a key: use --api-key-file, run --setup, or use --allow-anonymous"));
        }
        let tls = match (value("--http-tls-cert"), value("--http-tls-key")) {
            (Some(_), _) | (_, Some(_)) if flag("--http-tls-auto") => return Err(bad("--http-tls-auto makes the certificate: leave --http-tls-cert and --http-tls-key out")),
            (Some(cert), Some(key)) => Some(mqtt_tls::load_config_with_client_ca(&std::fs::read(cert)?, &std::fs::read(key)?, None)?),
            (None, None) if flag("--http-tls-auto") => {
                let directory = std::path::PathBuf::from(format!("{data}.tls"));
                let names: Vec<String> = args.windows(2).filter(|w| w[0] == "--http-tls-name").map(|w| w[1].clone()).collect();
                let (cert, key) = tls_auto::load_or_create(&directory, &names)?;
                println!("HTTPS with a self-signed certificate: clients trust {}", directory.join("http.pem").display());
                Some(mqtt_tls::load_config_with_client_ca(&cert, &key, None)?)
            }
            (None, None) => None,
            _ => return Err(bad("--http-tls-cert and --http-tls-key must be given together")),
        };
        let listener = TcpListener::bind(format!("{bind}:{http_port}"))?;
        println!("HTTP API on {bind}:{http_port}/api/v1");
        let state = Arc::clone(&state);
        {
            let state = Arc::clone(&state);
            thread::spawn(move || history::run(&state));
        }
        thread::spawn(move || http::serve(listener, state, keys, tls));
    }
    if let Some(metrics_port) = value("--metrics-port") {
        // Off this machine the numbers are only for who holds the token.
        if !loopback && state.line_token.is_none() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "--metrics-port on the network needs a token (--token-file)"));
        }
        let listener = TcpListener::bind(format!("{bind}:{metrics_port}"))?;
        println!("metrics on http://{bind}:{metrics_port}/metrics");
        let state = Arc::clone(&state);
        thread::spawn(move || metrics::serve(listener, state));
    }
    let listener = TcpListener::bind(format!("{bind}:{port}"))?;
    println!("MACBETH server (Rust) listening on {bind}:{port}, data in {data}");
    let open = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    for stream in listener.incoming().flatten() {
        let Some(slot) = Slot::take(&open, state.max_connections) else { continue };
        let state = Arc::clone(&state);
        thread::spawn(move || {
            serve(stream, state);
            drop(slot);
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_round_trip() {
        for input in [&b""[..], b"f", b"fo", b"foo", b"foobar", &[0u8, 255, 128]] {
            assert_eq!(b64_decode(&b64_encode(input)).unwrap(), input);
        }
        assert_eq!(b64_encode(b"hi"), "aGk=");
    }

    #[test]
    fn publish_then_read_over_the_text_protocol() {
        let dir = std::env::temp_dir().join(format!("macbeth-server-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = State::new(Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap());
        let mut out = Vec::new();
        handle(&format!("PUB sensors/room1 {}", b64_encode(b"21.5")), &state, &mut out).unwrap();
        handle("READ 0 10", &state, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.starts_with("OK 0\n"));
        assert!(text.contains(&format!("0 ") ) && text.contains("sensors/room1"));
        assert!(text.ends_with("END\n"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn keys_and_topics_with_spaces_survive_a_restart() {
        let dir = std::env::temp_dir().join(format!("macbeth-server-k-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let open = || {
            let state = State::new(Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap());
            state.with_queues_dir(dir.join("queues"))
        };
        {
            let state = open();
            handle("QCREATE jobs 3 30000", &state, &mut Vec::new()).unwrap();
            enqueue(&state, "jobs", "two words", b"v", 0, Some("a key")).unwrap();
        }
        let state = open();
        restore_queues(&state).unwrap();
        let lease = state.queues.lock().unwrap().get_mut("jobs").unwrap().dequeue(now_ms(), 1).remove(0);
        assert_eq!((lease.message.topic.as_str(), lease.message.key.as_deref()), ("two words", Some("a key")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn headers_and_words_patterns_match_as_in_dotnet() {
        assert!(exchanges::headers_match("any,color=red", "size=1,color=red"));
        assert!(!exchanges::headers_match("all,color=red,size=2", "size=1,color=red"));
        assert!(exchanges::words_match("it.*", "it.sport") && !exchanges::words_match("it.*", "it.sport.f1"));
    }

    #[test]
    fn rejects_wildcard_topics() {
        let dir = std::env::temp_dir().join(format!("macbeth-server-w-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = State::new(Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap());
        let mut out = Vec::new();
        handle("PUB a/+ aGk=", &state, &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "ERR bad topic or payload\n");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn queue_commands_lease_ack_and_dead_letter() {
        let dir = std::env::temp_dir().join(format!("macbeth-server-q-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = State::new(Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap());
        let mut out = Vec::new();
        let mut run = |line: &str| -> String {
            out.clear();
            handle(line, &state, &mut out).unwrap();
            String::from_utf8(out.clone()).unwrap()
        };
        assert_eq!(run("QCREATE orders 2 30000"), "OK created\n");
        assert_eq!(run(&format!("QPUB orders orders/created {}", b64_encode(b"o1"))), "OK 0\n");
        let lease = run("QDEQ orders 1");
        let token = lease.split(' ').nth(1).unwrap().to_string();
        assert!(lease.starts_with("L "));
        assert_eq!(run(&format!("QACK orders {token}")), "OK 1\n");
        assert_eq!(run(&format!("QACK orders {token}")), "OK 0\n");
        assert!(run("QSTATS orders").starts_with("STATS ready=0"));
        assert!(run("QPUB missing a/b aGk=").starts_with("ERR no such queue"));
        assert!(run("QCREATE bad/name 1 1").starts_with("ERR usage"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn consumer_groups_read_commit_and_lag() {
        let dir = std::env::temp_dir().join(format!("macbeth-grp-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let log = Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap();
        let groups = Groups::open(dir.join("data.groups")).unwrap();
        let state = State::new(log, groups);
        let mut out = Vec::new();
        for n in 0..3 {
            handle(&format!("PUB t/x {}", b64_encode(format!("m{n}").as_bytes())), &state, &mut out).unwrap();
        }
        out.clear();
        handle("GREAD billing 10", &state, &mut out).unwrap();
        assert_eq!(String::from_utf8(out.clone()).unwrap().lines().count(), 4);
        out.clear();
        handle("GCOMMIT billing 2", &state, &mut out).unwrap();
        handle("GLAG billing", &state, &mut out).unwrap();
        handle("GROUPS", &state, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("OK 2"));
        assert!(text.contains("LAG 1"));
        assert!(text.contains("GROUP billing"));
        out = Vec::new();
        handle("GCOMMIT billing 99", &state, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().starts_with("ERR"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retain_command_removes_old_segments() {
        let dir = std::env::temp_dir().join(format!("macbeth-ret-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let log = Log::open(dir.join("data"), 128).unwrap();
        let state = State::new(log, Groups::open(dir.join("g")).unwrap());
        let mut out = Vec::new();
        for n in 0..30 {
            handle(&format!("PUB t/x {}", b64_encode(format!("message-{n:04}").as_bytes())), &state, &mut out).unwrap();
        }
        out.clear();
        handle("RETAIN BYTES 200", &state, &mut out).unwrap();
        let text = String::from_utf8(out.clone()).unwrap();
        assert!(text.starts_with("OK ") && text.trim() != "OK 0");
        out.clear();
        handle("RETAIN", &state, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().starts_with("ERR"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn durable_queue_survives_restart_with_priority_and_acks() {
        let dir = std::env::temp_dir().join(format!("macbeth-qdur-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let make_state = || {
            State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap())
                .with_queues_dir(dir.join("data.queues"))
        };
        {
            let state = make_state();
            restore_queues(&state).unwrap();
            let mut out = Vec::new();
            handle("QCREATE jobs 5 30000", &state, &mut out).unwrap();
            handle(&format!("QPUB jobs jobs/a {} 0", b64_encode(b"low1")), &state, &mut out).unwrap();
            handle(&format!("QPUB jobs jobs/a {} 9", b64_encode(b"urgent")), &state, &mut out).unwrap();
            handle(&format!("QPUB jobs jobs/a {} 0", b64_encode(b"low2")), &state, &mut out).unwrap();
            out.clear();
            // Acknowledge the urgent message: it must not come back after a restart.
            handle("QDEQ jobs 1", &state, &mut out).unwrap();
            let text = String::from_utf8(out.clone()).unwrap();
            let token = text.lines().next().unwrap().split(' ').nth(1).unwrap().to_string();
            let mut out2 = Vec::new();
            handle(&format!("QACK jobs {token}"), &state, &mut out2).unwrap();
            assert_eq!(String::from_utf8(out2).unwrap().trim(), "OK 1");
        }

        let state = make_state();
        assert_eq!(restore_queues(&state).unwrap(), 2);
        let mut out = Vec::new();
        handle("QDEQ jobs 5", &state, &mut out).unwrap();
        let payloads: Vec<String> = String::from_utf8(out).unwrap()
            .lines()
            .filter(|l| l.starts_with("L "))
            .map(|l| String::from_utf8(b64_decode(l.split(' ').nth(5).unwrap()).unwrap()).unwrap())
            .collect();
        assert_eq!(payloads, vec!["low1".to_string(), "low2".to_string()]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn queue_ttl_and_maximum_length_hold_across_a_restart() {
        let dir = std::env::temp_dir().join(format!("macbeth-qlimit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let make_state = || {
            State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap())
                .with_queues_dir(dir.join("data.queues"))
        };
        let ask = |state: &State, line: &str| {
            let mut out = Vec::new();
            handle(line, state, &mut out).unwrap();
            String::from_utf8(out).unwrap().trim().to_string()
        };
        let publish = |state: &State, queue: &str, text: &str| assert!(ask(state, &format!("QPUB {queue} t/a {}", b64_encode(text.as_bytes()))).starts_with("OK "));
        {
            let state = make_state();
            assert!(ask(&state, "QCREATE bad 5 30000 max=0").starts_with("ERR"));
            assert!(ask(&state, "QCREATE bad 5 30000 ttl=x").starts_with("ERR"));
            assert_eq!(ask(&state, "QCREATE short 5 30000 max=2"), "OK created");
            assert_eq!(ask(&state, "QCREATE brief 5 30000 failed/brief ttl=300"), "OK created");
            ["a", "b", "c"].iter().for_each(|t| publish(&state, "short", t));
            publish(&state, "brief", "old");
        }
        std::thread::sleep(std::time::Duration::from_millis(400));
        let state = make_state();
        restore_queues(&state).unwrap();
        assert_eq!(ask(&state, "QDEQ brief 5"), "END", "the age counts from the publish, not from the restart");
        publish(&state, "short", "d");
        let leases = ask(&state, "QDEQ short 5");
        let texts: Vec<_> = leases.lines().filter(|l| l.starts_with("L ")).map(|l| l.split(' ').nth(5).unwrap().to_string()).collect();
        assert_eq!(texts, [b64_encode(b"c"), b64_encode(b"d")]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_message_put_in_a_queue_holds_its_place_and_priority_through_restarts() {
        let dir = std::env::temp_dir().join(format!("macbeth-qdirect-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let make_state = || {
            let state = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap())
                .with_queues_dir(dir.join("data.queues"));
            restore_queues(&state).unwrap();
            state
        };
        let ask = |state: &State, line: &str| {
            let mut out = Vec::new();
            handle(line, state, &mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        let token = |reply: &str| reply.lines().next().unwrap().split(' ').nth(1).unwrap().to_string();
        {
            let state = make_state();
            ask(&state, "QCREATE jobs 1 30000");
            ask(&state, &format!("QPUB jobs anywhere/at-all {} 0", b64_encode(b"acked")));
            let leased = ask(&state, "QDEQ jobs 1");
            ask(&state, &format!("QACK jobs {}", token(&leased)));
            ask(&state, &format!("QPUB jobs anywhere/at-all {} 7", b64_encode(b"urgent")));
            let leased = ask(&state, "QDEQ jobs 1");
            ask(&state, &format!("QNACK jobs {} 0", token(&leased)));
        }

        let state = make_state();
        assert!(ask(&state, "QSTATS jobs").contains("ready=0 delayed=0 leased=0 dead=1"), "the acknowledged one must not come back");
        ask(&state, &format!("QPUB jobs anywhere/at-all {} 0", b64_encode(b"ordinary")));
        assert_eq!(ask(&state, "QREPLAY jobs 10").trim(), "OK 1");
        let got = ask(&state, "QDEQ jobs 10");
        let order: Vec<&str> = got.lines().filter_map(|l| l.split(' ').nth(5)).collect();
        assert_eq!(order, [b64_encode(b"urgent"), b64_encode(b"ordinary")]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dead_letters_stay_dead_across_restart_until_replayed() {
        let dir = std::env::temp_dir().join(format!("macbeth-qdead-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let make_state = || {
            State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap())
                .with_queues_dir(dir.join("data.queues"))
        };
        let stats = |state: &State| {
            let mut out = Vec::new();
            handle("QSTATS jobs", state, &mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        {
            let state = make_state();
            restore_queues(&state).unwrap();
            let mut out = Vec::new();
            handle("QCREATE jobs 1 30000", &state, &mut out).unwrap();
            handle(&format!("QPUB jobs jobs/a {} 0", b64_encode(b"poison")), &state, &mut out).unwrap();
            out.clear();
            handle("QDEQ jobs 1", &state, &mut out).unwrap();
            let token = String::from_utf8(out).unwrap().lines().next().unwrap().split(' ').nth(1).unwrap().to_string();
            let mut nack = Vec::new();
            handle(&format!("QNACK jobs {token} 0"), &state, &mut nack).unwrap();
            assert!(stats(&state).contains("dead=1"), "{}", stats(&state));
        }

        let state = make_state();
        restore_queues(&state).unwrap();
        assert!(stats(&state).contains("ready=0"), "dead letter must not be ready after restart: {}", stats(&state));
        assert!(stats(&state).contains("dead=1"), "dead letter must survive restart: {}", stats(&state));

        let mut out = Vec::new();
        handle("QREPLAY jobs 10", &state, &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap().trim(), "OK 1");
        drop(state);

        let state = make_state();
        restore_queues(&state).unwrap();
        assert!(stats(&state).contains("ready=1"), "replayed message must be ready after restart: {}", stats(&state));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delayed_retries_survive_restart_and_promotions_are_journaled() {
        let dir = std::env::temp_dir().join(format!("macbeth-qdelay-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let make_state = || {
            State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap())
                .with_queues_dir(dir.join("data.queues"))
        };
        let stats = |state: &State| {
            let mut out = Vec::new();
            handle("QSTATS jobs", state, &mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        let lease_token = |state: &State| {
            let mut out = Vec::new();
            handle("QDEQ jobs 1", state, &mut out).unwrap();
            String::from_utf8(out).unwrap().lines().next().unwrap().split(' ').nth(1).unwrap().to_string()
        };
        {
            let state = make_state();
            restore_queues(&state).unwrap();
            let mut out = Vec::new();
            handle("QCREATE jobs 5 30000", &state, &mut out).unwrap();
            handle(&format!("QPUB jobs jobs/a {} 0", b64_encode(b"slow")), &state, &mut out).unwrap();
            handle(&format!("QPUB jobs jobs/a {} 0", b64_encode(b"quick")), &state, &mut out).unwrap();
            let slow = lease_token(&state);
            let mut nack = Vec::new();
            handle(&format!("QNACK jobs {slow} 3600000"), &state, &mut nack).unwrap();
            let quick = lease_token(&state);
            let mut nack2 = Vec::new();
            handle(&format!("QNACK jobs {quick} 1"), &state, &mut nack2).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(20));
            // Promotion happens on the next dequeue: the quick retry becomes ready and is leased again.
            let again = lease_token(&state);
            let mut ack = Vec::new();
            handle(&format!("QACK jobs {again}"), &state, &mut ack).unwrap();
            assert!(stats(&state).contains("delayed=1"), "{}", stats(&state));
        }

        let state = make_state();
        restore_queues(&state).unwrap();
        let s = stats(&state);
        assert!(s.contains("delayed=1"), "long delay must survive restart: {s}");
        assert!(s.contains("ready=0"), "delayed message must not be ready after restart: {s}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn delivery_attempts_survive_restart() {
        let dir = std::env::temp_dir().join(format!("macbeth-qattempt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let make_state = || {
            State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap())
                .with_queues_dir(dir.join("data.queues"))
        };
        let dequeue_one = |state: &State| {
            let mut out = Vec::new();
            handle("QDEQ jobs 1", state, &mut out).unwrap();
            let line = String::from_utf8(out).unwrap().lines().next().unwrap().to_string();
            let parts: Vec<&str> = line.split(' ').collect();
            (parts[1].to_string(), parts[3].parse::<u32>().unwrap())
        };
        {
            let state = make_state();
            restore_queues(&state).unwrap();
            let mut out = Vec::new();
            handle("QCREATE jobs 3 30000", &state, &mut out).unwrap();
            handle(&format!("QPUB jobs jobs/a {} 0", b64_encode(b"flaky")), &state, &mut out).unwrap();
            let (token, attempt) = dequeue_one(&state);
            assert_eq!(attempt, 1);
            let mut nack = Vec::new();
            handle(&format!("QNACK jobs {token} 0"), &state, &mut nack).unwrap();
        }

        let state = make_state();
        restore_queues(&state).unwrap();
        let (_, attempt) = dequeue_one(&state);
        assert_eq!(attempt, 2, "the delivery count must continue after a restart");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dead_letters_are_published_to_the_queue_dead_letter_topic_and_survive_restart() {
        let dir = std::env::temp_dir().join(format!("macbeth-server-dlx-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let make_state = || {
            let st = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap());
            st.with_queues_dir(dir.join("queues"))
        };
        let dead_topic_records = |state: &State| -> Vec<(String, Vec<u8>)> {
            state
                .log
                .lock()
                .unwrap()
                .read(0, 1000)
                .unwrap()
                .into_iter()
                .filter(|r| r.envelope.topic == "dead.jobs")
                .map(|r| (r.envelope.topic, r.envelope.payload))
                .collect()
        };

        let state = make_state();
        restore_queues(&state).unwrap();
        let mut out = Vec::new();
        let mut run = |state: &State, line: &str| -> String {
            out.clear();
            handle(line, state, &mut out).unwrap();
            String::from_utf8(out.clone()).unwrap()
        };
        assert_eq!(run(&state, "QCREATE jobs 1 30000 dead.jobs"), "OK created\n");
        assert_eq!(run(&state, &format!("QPUB jobs jobs/a {}", b64_encode(b"bad-1"))), "OK 0\n");
        let lease = run(&state, "QDEQ jobs 1");
        let token = lease.split(' ').nth(1).unwrap().to_string();
        assert_eq!(run(&state, &format!("QNACK jobs {token} 0")), "OK 1\n");
        assert_eq!(dead_topic_records(&state), vec![("dead.jobs".to_string(), b"bad-1".to_vec())], "dead letter published");
        drop(state);

        // After a restart the dead-letter topic is restored from the journal, and a new death is published too.
        let state = make_state();
        restore_queues(&state).unwrap();
        assert_eq!(run(&state, &format!("QPUB jobs jobs/b {}", b64_encode(b"bad-2"))), "OK 1\n");
        let lease = run(&state, "QDEQ jobs 1");
        let token = lease.split(' ').nth(1).unwrap().to_string();
        assert_eq!(run(&state, &format!("QNACK jobs {token} 0")), "OK 1\n");
        let published = dead_topic_records(&state);
        assert_eq!(published.len(), 2, "both deaths published, the first one not republished on restart");
        assert_eq!(published[1], ("dead.jobs".to_string(), b"bad-2".to_vec()));
        assert!(run(&state, "QCREATE bad 1 1 bad/topic#").starts_with("ERR usage"), "invalid dead-letter topic refused");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compact_command_keeps_latest_per_key_and_offsets_on_a_live_log() {
        let dir = std::env::temp_dir().join(format!("macbeth-server-compact-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap());
        {
            let mut log = state.log.lock().unwrap();
            for (key, payload) in [("a", "1"), ("b", "1"), ("a", "2"), ("a", "3"), ("c", "1"), ("c", "")] {
                log.append(&Envelope { topic: "dev/state".into(), payload: payload.as_bytes().to_vec(), timestamp_ms: 0, key: Some(key.into()), properties: Vec::new() }).unwrap();
            }
        }
        let mut out = Vec::new();
        handle("COMPACT", &state, &mut out).unwrap();
        let reply = String::from_utf8(out.clone()).unwrap();
        let mut nums = reply.trim().strip_prefix("OK ").unwrap().split(' ').map(|n| n.parse::<u64>().unwrap());
        let (before, after) = (nums.next().unwrap(), nums.next().unwrap());
        assert!(after < before, "compaction reduced the log: {before} -> {after}");

        let kept: Vec<(i64, String)> = state
            .log
            .lock()
            .unwrap()
            .read(0, 100)
            .unwrap()
            .into_iter()
            .map(|r| (r.offset, String::from_utf8(r.envelope.payload).unwrap()))
            .collect();
        assert_eq!(kept, vec![(1, "1".to_string()), (3, "3".to_string())], "latest of a and b kept; c was tombstoned; offsets unchanged");

        // The live log keeps appending after compaction, with the next offset unchanged.
        let next = state.log.lock().unwrap().append(&Envelope { topic: "dev/state".into(), payload: b"after".to_vec(), timestamp_ms: 0, key: None, properties: Vec::new() }).unwrap();
        assert_eq!(next, 6);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn bulk_publish_over_tcp_reports_progress_and_keeps_the_stream_in_step() {
        use std::io::BufRead;
        let dir = std::env::temp_dir().join(format!("macbeth-server-bulk-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = Arc::new(State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap()));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        {
            let state = Arc::clone(&state);
            thread::spawn(move || {
                for stream in listener.incoming().flatten() {
                    let state = Arc::clone(&state);
                    thread::spawn(move || serve(stream, state));
                }
            });
        }

        let stream = TcpStream::connect(addr).unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        // 1001 payloads, one of them invalid base64; then a PING to prove the connection is still in step.
        let mut body = String::from("BULK bulk/ingest 1001\n");
        for i in 0..1001 {
            if i == 500 {
                body.push_str("!!!not base64!!!\n");
            } else {
                body.push_str(&format!("{}\n", b64_encode(format!("m{i}").as_bytes())));
            }
        }
        body.push_str("PING\n");
        writer.write_all(body.as_bytes()).unwrap();

        let mut replies = Vec::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let line = line.trim_end().to_string();
            let done = line.starts_with("OK ");
            replies.push(line);
            if done {
                break;
            }
        }
        assert_eq!(replies[0], "READY");
        assert_eq!(replies[1], "PROGRESS 1000", "progress every 1000 lines");
        assert_eq!(replies.last().unwrap(), "OK 1000 1 0 999", "stored, rejected, first and last offset");
        let mut pong = String::new();
        reader.read_line(&mut pong).unwrap();
        assert_eq!(pong.trim_end(), "PONG", "the stream stayed in step after the bulk");
        assert_eq!(state.log.lock().unwrap().next_offset(), 1000);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dedup_presence_and_connection_rate_limit_over_tcp() {
        use std::io::BufRead;
        use std::time::Instant;
        let dir = std::env::temp_dir().join(format!("macbeth-server-services-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = Arc::new(State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap()));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        {
            let state = Arc::clone(&state);
            thread::spawn(move || {
                for stream in listener.incoming().flatten() {
                    let state = Arc::clone(&state);
                    thread::spawn(move || serve(stream, state));
                }
            });
        }
        let stream = TcpStream::connect(addr).unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        let mut ask = |line: &str| -> String {
            writeln!(writer, "{line}").unwrap();
            let mut reply = String::new();
            reader.read_line(&mut reply).unwrap();
            reply.trim_end().to_string()
        };

        assert_eq!(ask("DEDUP order-7 60000"), "OK 1");
        assert_eq!(ask("DEDUP order-7 60000"), "OK 0", "duplicate refused");
        assert_eq!(ask(&format!("PRESENCE SET dev-1 60000 {}", b64_encode(b"online"))), "OK");
        assert_eq!(ask("PRESENCE GET dev-1"), format!("PRESENT {}", b64_encode(b"online")));
        assert_eq!(ask("PRESENCE GET nobody"), "ABSENT");
        assert_eq!(ask("PRESENCE CLEAR dev-1"), "OK 1");
        assert_eq!(ask("PRESENCE GET dev-1"), "ABSENT");
        assert!(ask("PRESENCE SET dev-2 0 ###").starts_with("ERR usage"));

        // Rate limit on this connection: 10 per second, burst 1. Five commands take at least about 400 ms.
        assert_eq!(ask("RATE 10 1"), "OK 10 1");
        let started = Instant::now();
        for _ in 0..5 {
            assert_eq!(ask("PING"), "PONG");
        }
        assert!(started.elapsed() >= std::time::Duration::from_millis(350), "throttled: {:?}", started.elapsed());
        assert_eq!(ask("RATE OFF"), "OK off");
        assert!(ask("RATE nope").starts_with("ERR usage"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_at_starts_at_the_first_record_at_or_after_a_time() {
        let dir = std::env::temp_dir().join(format!("macbeth-server-readat-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap());
        {
            // 5000 records, timestamp equal to the offset: the search crosses several read batches.
            let mut log = state.log.lock().unwrap();
            for i in 0..5000i64 {
                log.append(&Envelope { topic: "t/x".into(), payload: vec![b'a'], timestamp_ms: i, key: None, properties: Vec::new() }).unwrap();
            }
        }
        let mut out = Vec::new();
        handle("READ AT 4500 2", &state, &mut out).unwrap();
        let text = String::from_utf8(out.clone()).unwrap();
        let offsets: Vec<&str> = text.lines().filter(|l| *l != "END").map(|l| l.split(' ').next().unwrap()).collect();
        assert_eq!(offsets, vec!["4500", "4501"]);
        assert!(text.ends_with("END\n"));

        out.clear();
        handle("READ AT 4500.5 2", &state, &mut out).unwrap();
        assert!(String::from_utf8(out.clone()).unwrap().starts_with("ERR usage"), "time must be an integer");

        out.clear();
        handle("READ AT 999999 5", &state, &mut out).unwrap();
        assert_eq!(String::from_utf8(out.clone()).unwrap(), "END\n", "no record at or after that time");

        out.clear();
        handle("READ 10 1", &state, &mut out).unwrap();
        assert!(String::from_utf8(out).unwrap().starts_with("10 "), "plain READ by offset still works");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Starts the line protocol on a free port with the given settings.
    fn line_server(name: &str, configure: impl FnOnce(&mut State)) -> std::net::SocketAddr {
        let dir = std::env::temp_dir().join(format!("macbeth-server-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut state = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap());
        configure(&mut state);
        let state = Arc::new(state);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let state = Arc::clone(&state);
                thread::spawn(move || serve(stream, state));
            }
        });
        addr
    }

    /// Sends one line and returns the reply, or an empty string when the server closed the connection.
    fn exchange(stream: &mut (impl Read + Write), line: &str) -> String {
        let _ = stream.write_all(format!("{line}\n").as_bytes()).and_then(|_| stream.flush());
        let mut reply = Vec::new();
        let mut byte = [0u8; 1];
        while stream.read(&mut byte).is_ok_and(|n| n == 1) && byte[0] != b'\n' {
            reply.push(byte[0]);
        }
        String::from_utf8(reply).unwrap()
    }

    #[test]
    fn a_token_is_required_when_configured() {
        let addr = line_server("token", |s| s.line_token = Some("0123456789abcdef".into()));
        let mut anonymous = TcpStream::connect(addr).unwrap();
        assert_eq!(exchange(&mut anonymous, "PING"), "ERR authentication required");
        assert_eq!(exchange(&mut anonymous, "PING"), "", "closed after the refusal");
        let mut wrong = TcpStream::connect(addr).unwrap();
        assert_eq!(exchange(&mut wrong, "AUTH 0123456789abcdeX"), "ERR authentication required");
        let mut right = TcpStream::connect(addr).unwrap();
        assert_eq!(exchange(&mut right, "AUTH 0123456789abcdef"), "OK");
        assert_eq!(exchange(&mut right, "PING"), "PONG");
    }

    #[test]
    fn a_line_over_the_limit_closes_the_connection() {
        let addr = line_server("longline", |_| {});
        let mut client = TcpStream::connect(addr).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let _ = client.write_all(&vec![b'a'; MAX_LINE as usize + 10]);
        let mut byte = [0u8; 1];
        // Closed by the server: end of stream, or a reset because unread bytes were pending.
        match client.read(&mut byte) {
            Ok(n) => assert_eq!(n, 0),
            Err(e) => assert_eq!(e.kind(), io::ErrorKind::ConnectionReset),
        }
    }

    #[test]
    fn the_line_protocol_speaks_tls_with_the_test_certificate() {
        use rustls::pki_types::{pem::PemObject, CertificateDer, ServerName};
        const CA: &[u8] = include_bytes!("../../../../tests/fixtures/tls/ca.pem");
        const CERT: &[u8] = include_bytes!("../../../../tests/fixtures/tls/server.pem");
        const KEY: &[u8] = include_bytes!("../../../../tests/fixtures/tls/server-key.pem");
        let config = mqtt_tls::load_config_with_client_ca(CERT, KEY, None).unwrap();
        let addr = line_server("linetls", |s| {
            s.line_tls = Some(config);
            s.line_token = Some("0123456789abcdef".into());
        });
        let mut roots = rustls::RootCertStore::empty();
        roots.add(CertificateDer::from_pem_slice(CA).unwrap()).unwrap();
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let tcp = TcpStream::connect(addr).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let conn = rustls::ClientConnection::new(Arc::new(client), ServerName::try_from("localhost").unwrap()).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, tcp);
        assert_eq!(exchange(&mut tls, "AUTH 0123456789abcdef"), "OK");
        assert_eq!(exchange(&mut tls, "PUB t/a aGk="), "OK 0");
        assert_eq!(exchange(&mut tls, "PING"), "PONG");
    }

    #[test]
    fn partitioned_topics_and_groups_work_over_the_protocol() {
        let dir = std::env::temp_dir().join(format!("macbeth-server-part-dir-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let addr = line_server("partitions", |s| s.partitioned_dir = dir);
        let mut c = TcpStream::connect(addr).unwrap();
        assert_eq!(exchange(&mut c, "PPUB orders - aGk="), "ERR no such topic");
        assert_eq!(exchange(&mut c, "PCREATE ../up 2"), "ERR bad topic name");
        assert_eq!(exchange(&mut c, "PCREATE orders 2"), "OK 2");
        assert!(exchange(&mut c, "PCREATE orders 3").starts_with("ERR"));
        let first = exchange(&mut c, "PPUB orders aw== aGk= p1 1");
        assert!(first.starts_with("OK "), "{first}");
        assert_eq!(exchange(&mut c, "PPUB orders aw== aGk= p1 1"), first.replace("OK", "DUP"));
        assert_eq!(exchange(&mut c, "PJOIN orders billing a"), "OK 1 0,1");
        assert!(exchange(&mut c, "PPOLL orders billing a 1 10").starts_with("R "));
        let mut byte = [0u8; 4];
        c.read_exact(&mut byte).unwrap();
        assert_eq!(&byte, b"END\n");
        let partition = first.split(' ').nth(1).unwrap().to_string();
        assert_eq!(exchange(&mut c, &format!("PCOMMIT orders billing a 1 {partition} 1")), "OK");
        assert_eq!(exchange(&mut c, "PLAG orders billing"), "OK 0");
        assert_eq!(exchange(&mut c, "PJOIN orders billing b"), "OK 2 1");
        assert_eq!(exchange(&mut c, "PPOLL orders billing a 1 10"), "ERR rebalance");
    }

    #[test]
    fn unsafe_and_case_colliding_names_are_refused() {
        let addr = line_server("names", |_| {});
        let mut c = TcpStream::connect(addr).unwrap();
        for bad in ["C:", "a/b", r"a\b"] {
            assert!(exchange(&mut c, &format!("QCREATE {bad} 3 1000")).starts_with("ERR"), "{bad}");
        }
        assert_eq!(exchange(&mut c, "QCREATE orders 3 1000"), "OK created");
        assert!(exchange(&mut c, "QCREATE Orders 3 1000").starts_with("ERR"));
        assert!(exchange(&mut c, "GCOMMIT billing 0").starts_with("OK"));
        assert!(exchange(&mut c, "GCOMMIT Billing 0").starts_with("ERR"));
    }

    /// The same scenario as `ExchangeTests.Exchanges_route_to_bound_queues` of the .NET broker.
    #[test]
    fn exchanges_route_to_bound_queues() {
        let addr = line_server("exchanges", |_| {});
        let mut c = TcpStream::connect(addr).unwrap();
        for (line, reply) in [
            ("QCREATE eu 3 60000", "OK created"),
            ("QCREATE all 3 60000", "OK created"),
            ("XDECLARE orders topic", "OK"),
            ("XDECLARE news fanout", "OK"),
            ("XDECLARE orders direct", "ERR the exchange exists with another type"),
            ("XBIND orders missing #", "ERR no such queue"),
            ("XPUB missing k aGk=", "ERR no such exchange"),
            ("XPUB orders eu/it aGk=", "OK 0"),
            ("XBIND orders eu eu/+", "OK"),
            ("XBIND orders all #", "OK"),
            ("XBIND news all ignored", "OK"),
            ("XPUB orders eu/it b25l", "OK 2"),
            ("XPUB orders us/ny dHdv", "OK 1"),
            ("XPUB news anything dGhyZWU=", "OK 1"),
            ("XUNBIND orders eu eu/+", "OK 1"),
            ("XUNBIND orders eu eu/+", "OK 0"),
            ("XPUB orders eu/it YWZ0ZXI=", "OK 1"),
        ] {
            assert_eq!(exchange(&mut c, line), reply, "{line}");
        }
        assert!(exchange(&mut c, "QDEQ eu 10").ends_with(" eu/it b25l"));
        let mut end = [0u8; 4];
        c.read_exact(&mut end).unwrap();
        assert_eq!(&end, b"END\n");
    }

    #[test]
    fn exchanges_and_bindings_survive_a_restart() {
        let file = std::env::temp_dir().join(format!("macbeth-exchanges-{}", std::process::id()));
        let _ = std::fs::remove_file(&file);
        for (script, last) in [(["XDECLARE x direct", "QCREATE q 3 1000", "XBIND x q k"], "OK"), (["QCREATE q 3 1000", "XDECLARE x direct", "XPUB x k aGk="], "OK 1")] {
            let path = file.clone();
            let addr = line_server("exchange-restart", move |s| s.exchanges = Mutex::new(exchanges::Exchanges::open(path).unwrap()));
            let mut c = TcpStream::connect(addr).unwrap();
            let replies: Vec<String> = script.iter().map(|line| exchange(&mut c, line)).collect();
            assert_eq!(replies[2], last, "{replies:?}");
        }
    }

    #[test]
    fn concurrent_durable_appends_lose_nothing_across_segment_rolls() {
        let dir = std::env::temp_dir().join(format!("macbeth-group-commit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let open = || Log::open(dir.join("data"), 512).unwrap();
        let state = Arc::new(State::new(open(), Groups::open(dir.join("groups")).unwrap()));
        let threads: Vec<_> = (0..8)
            .map(|t| {
                let state = Arc::clone(&state);
                thread::spawn(move || {
                    for i in 0..50 {
                        state.append(&Envelope::new("t", format!("{t}-{i}").into_bytes(), 1)).unwrap();
                    }
                })
            })
            .collect();
        threads.into_iter().for_each(|t| t.join().unwrap());
        assert_eq!(*state.durable.lock().unwrap(), 400);
        drop(state);
        assert_eq!(open().read(0, 1000).unwrap().len(), 400);
    }

    fn txn_state(dir: &std::path::Path) -> State {
        let mut state = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("groups")).unwrap());
        state.partitioned_dir = dir.join("partitioned");
        state.open_transactions(dir.join("transaction")).unwrap();
        state
    }

    fn fresh_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("macbeth-txn-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn run(state: &State, open: &mut Option<txn::Transaction>, line: &str) -> String {
        let mut out = Vec::new();
        if line.starts_with('T') {
            txn::handle(line, state, open, &mut out).unwrap();
        } else {
            handle(line, state, &mut out).unwrap();
        }
        String::from_utf8(out).unwrap().trim_end().to_string()
    }

    #[test]
    fn a_transaction_takes_effect_together_or_not_at_all() {
        let dir = fresh_dir("basic");
        let state = txn_state(&dir);
        let mut open = None;
        assert_eq!(run(&state, &mut open, "PCREATE orders 1"), "OK 1");
        assert_eq!(run(&state, &mut open, "PPUB orders - aGk="), "OK 0 0");
        assert_eq!(run(&state, &mut open, "PJOIN orders billing w"), "OK 1 0");
        assert_eq!(run(&state, &mut open, "TCOMMIT"), "ERR no transaction");

        // A stale generation refuses the whole transaction.
        for line in ["TBEGIN", "TPUB audit aGk=", "TPPUB orders - aGk=", "TOFFSET orders billing w 9 0 1"] {
            assert_eq!(run(&state, &mut open, line), "OK", "{line}");
        }
        assert_eq!(run(&state, &mut open, "TCOMMIT app 1"), "ERR rebalance");
        assert_eq!(state.log.lock().unwrap().next_offset(), 0);
        assert_eq!(run(&state, &mut open, "PLAG orders billing"), "OK 1");

        for line in ["TBEGIN", "TPUB audit aGk=", "TPPUB orders - aGk=", "TOFFSET orders billing w 1 0 1"] {
            assert_eq!(run(&state, &mut open, line), "OK", "{line}");
        }
        assert_eq!(run(&state, &mut open, "TCOMMIT app 1"), "OK 0 0:1");
        assert_eq!(run(&state, &mut open, "PLAG orders billing"), "OK 1");

        // The same sequence again, also after a restart, is not applied twice.
        drop(state);
        let state = txn_state(&dir);
        assert_eq!(run(&state, &mut open, "TBEGIN"), "OK");
        assert_eq!(run(&state, &mut open, "TPUB audit aGk="), "OK");
        assert_eq!(run(&state, &mut open, "TCOMMIT app 1"), "DUP");
        assert_eq!(state.log.lock().unwrap().next_offset(), 1);
    }

    /// The same scenario as `A_transaction_cut_by_a_crash_is_completed_at_start` of the .NET broker.
    #[test]
    fn a_transaction_cut_by_a_crash_is_completed_at_start() {
        let dir = fresh_dir("crash");
        {
            let state = txn_state(&dir);
            let mut open = None;
            assert_eq!(run(&state, &mut open, "PCREATE orders 1"), "OK 1");
            state.append(&Envelope::new("t", b"first".to_vec(), 1)).unwrap();
        }
        let b = |s: &str| b64_encode(s.as_bytes());
        std::fs::write(
            dir.join("transaction"),
            format!("L 0 1 {t} - {one}\nL 1 1 {t} - {two}\nP 0 0 1 {o} - {three}\nO orders g 0 1\nI app 7\n",
                t = b("t"), o = b("orders"), one = b("first"), two = b("second"), three = b("third")),
        )
        .unwrap();

        let state = txn_state(&dir);
        let records = state.log.lock().unwrap().read(0, 10).unwrap();
        assert_eq!(records.iter().map(|r| r.envelope.payload.as_slice()).collect::<Vec<_>>(), [&b"first"[..], b"second"]);
        let mut open = None;
        assert_eq!(run(&state, &mut open, "PLAG orders g"), "OK 0");
        assert_eq!(run(&state, &mut open, "TBEGIN"), "OK");
        assert_eq!(run(&state, &mut open, "TCOMMIT app 7"), "DUP");
        assert!(!dir.join("transaction").exists());
    }

    #[test]
    fn a_dead_letter_published_to_its_topic_reaches_mqtt_listeners() {
        let dir = std::env::temp_dir().join(format!("macbeth-dlx-listener-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap());
        let heard = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&heard);
        state.on_publish(move |topic, payload, _, _| sink.lock().unwrap().push((topic.to_string(), payload.to_vec())));
        let run = |line: &str| {
            let mut out = Vec::new();
            handle(line, &state, &mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        run("QCREATE jobs 1 30000 jobs.failed");
        run(&format!("QPUB jobs a/b {}", b64_encode(b"boom")));
        let token = run("QDEQ jobs 1").split(' ').nth(1).unwrap().to_string();
        assert_eq!(run(&format!("QNACK jobs {token} 0")), "OK 1\n");
        assert_eq!(*heard.lock().unwrap(), vec![("jobs.failed".to_string(), b"boom".to_vec())]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn headers_exchanges_and_exchange_bindings_route() {
        let dir = std::env::temp_dir().join(format!("macbeth-headers-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap());
        let run = |line: &str| {
            let mut out = Vec::new();
            handle(line, &state, &mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        run("QCREATE pdf 5 30000");
        run("QCREATE urgent 5 30000");
        assert_eq!(run("XDECLARE docs headers"), "OK\n");
        assert_eq!(run("XDECLARE alarms fanout"), "OK\n");
        assert_eq!(run("XBIND docs pdf all,type=pdf,lang=it"), "OK\n");
        assert_eq!(run("XBIND docs x:alarms any,prio=high,prio=max"), "OK\n");
        assert_eq!(run("XBIND alarms urgent -"), "OK\n");
        assert_eq!(run("XBIND alarms x:docs -"), "OK\n", "a cycle is allowed and followed once");
        assert!(run("XBIND docs pdf type=pdf").starts_with("ERR"));
        assert!(run("XBIND docs x:missing all,a=1").starts_with("ERR"));
        assert_eq!(run("XPUB docs type=pdf,lang=it aGk="), "OK 1\n");
        assert_eq!(run("XPUB docs type=pdf aGk="), "OK 0\n", "all of the headers are asked");
        assert_eq!(run("XPUB docs prio=high aGk="), "OK 1\n", "through the other exchange");
        assert!(run("QSTATS urgent").starts_with("STATS ready=1"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn metrics_list_queues_and_lag_and_long_polling_waits() {
        let dir = std::env::temp_dir().join(format!("macbeth-metrics-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap());
        let run = |line: &str| {
            let mut out = Vec::new();
            handle(line, &state, &mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        run("PUB t aGk=");
        run("QCREATE jobs 5 30000");
        run("GCOMMIT g 0");
        let text = metrics::render(&state).unwrap();
        assert!(text.contains("macbeth_log_next_offset 1\n"), "{text}");
        assert!(text.contains("macbeth_queue_ready{queue=\"jobs\"} 0\n"), "{text}");
        assert!(text.contains("macbeth_group_lag{group=\"g\"} 1\n"), "{text}");

        let started = std::time::Instant::now();
        wait_for_work("QDEQ jobs 1 200", &state);
        assert!(started.elapsed() >= Duration::from_millis(200), "nothing to take: it waits");
        thread::scope(|scope| {
            scope.spawn(|| {
                thread::sleep(Duration::from_millis(100));
                run("QPUB jobs t aGk=");
            });
            let started = std::time::Instant::now();
            wait_for_work("QDEQ jobs 1 10000", &state);
            assert!(started.elapsed() < Duration::from_secs(5), "a message ends the wait");
        });
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
