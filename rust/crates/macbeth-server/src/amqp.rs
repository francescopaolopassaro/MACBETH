//! AMQP 0-9-1 over the queues and exchanges of the server, for the clients of RabbitMQ, with the same behaviour as
//! the .NET `AmqpServer`. One virtual host; not for cluster nodes. A publish is copied into each queue it reaches.
//!
//! A queue stores the body alone when there is nothing else to remember (so the line protocol reads it as it is),
//! otherwise the body with its exchange, routing key and properties in front.

use crate::{b64_decode, b64_encode, enqueue, journal_line, mqtt, now_ms, persist_events, State};
use crate::{mqtt_tls, TlsWriter};
use macbeth_core::queue::{QueueOptions, WorkQueue, WRAPPED as MAGIC};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const FRAME_MAX: usize = 128 * 1024;
const CHANNEL_MAX: u16 = 2047;
const HEARTBEAT_SECONDS: u16 = 60;
const BATCH: usize = 64;
const MAX_MESSAGE: u64 = 8 * 1024 * 1024;
/// In a cluster a message is an entry of the replicated log.
const MAX_REPLICATED_MESSAGE: u64 = 1024 * 1024;
const NO_EXPIRY_MS: u64 = 315_360_000_000;

const METHOD: u8 = 1;
const HEADER: u8 = 2;
const BODY: u8 = 3;
const HEARTBEAT: u8 = 8;
const END: u8 = 0xCE;

#[derive(Debug)]
struct Fail {
    code: u16,
    text: String,
    connection: bool,
}

impl Fail {
    fn channel(code: u16, text: impl Into<String>) -> Self {
        Self { code, text: text.into(), connection: false }
    }

    fn connection(code: u16, text: impl Into<String>) -> Self {
        Self { code, text: text.into(), connection: true }
    }

    fn not_found(what: impl std::fmt::Display) -> Self {
        Self::channel(404, format!("NOT_FOUND - {what}"))
    }

    fn precondition(what: impl std::fmt::Display) -> Self {
        Self::channel(406, format!("PRECONDITION_FAILED - {what}"))
    }

    fn refused(what: &str) -> Self {
        Self::channel(403, format!("ACCESS_REFUSED - {what}"))
    }

    fn not_implemented(what: impl std::fmt::Display) -> Self {
        Self::connection(540, format!("NOT_IMPLEMENTED - {what}"))
    }

    fn syntax(what: &str) -> Self {
        Self::connection(502, format!("SYNTAX_ERROR - {what}"))
    }
}

impl From<io::Error> for Fail {
    fn from(e: io::Error) -> Self {
        Self::connection(541, format!("INTERNAL_ERROR - {e}"))
    }
}

type Outcome<T> = Result<T, Fail>;

// ---- values on the wire ----

#[derive(Debug, Clone)]
enum Value {
    Text(String),
    Number(i64),
    Bool(bool),
    Other,
}

impl Value {
    fn text(&self) -> Option<String> {
        match self {
            Value::Text(s) => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            Value::Bool(b) => Some(b.to_string()),
            Value::Other => None,
        }
    }
}

type Table = BTreeMap<String, Value>;

struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, at: 0 }
    }

    fn take(&mut self, count: usize) -> Outcome<&'a [u8]> {
        if count > self.data.len() - self.at {
            return Err(Fail::syntax("frame too short"));
        }
        let slice = &self.data[self.at..self.at + count];
        self.at += count;
        Ok(slice)
    }

    fn octet(&mut self) -> Outcome<u8> {
        Ok(self.take(1)?[0])
    }

    fn short(&mut self) -> Outcome<u16> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().expect("2 bytes")))
    }

    fn long(&mut self) -> Outcome<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().expect("4 bytes")))
    }

    fn long_long(&mut self) -> Outcome<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().expect("8 bytes")))
    }

    fn short_string(&mut self) -> Outcome<String> {
        let length = self.octet()? as usize;
        Ok(String::from_utf8_lossy(self.take(length)?).into_owned())
    }

    fn long_bytes(&mut self) -> Outcome<&'a [u8]> {
        let length = self.long()? as usize;
        self.take(length)
    }

    fn table(&mut self) -> Outcome<Table> {
        self.table_at(0)
    }

    fn table_at(&mut self, depth: u8) -> Outcome<Table> {
        let mut body = Reader::new(self.long_bytes()?);
        let mut table = Table::new();
        while body.at < body.data.len() {
            let name = body.short_string()?;
            let value = body.value(depth)?;
            table.insert(name, value);
        }
        Ok(table)
    }

    fn value(&mut self, depth: u8) -> Outcome<Value> {
        if depth > 8 {
            return Err(Fail::syntax("table nested too deeply"));
        }
        Ok(match self.octet()? {
            b't' => Value::Bool(self.octet()? != 0),
            b'b' => Value::Number(i64::from(self.octet()? as i8)),
            b'B' => Value::Number(i64::from(self.octet()?)),
            b's' => Value::Number(i64::from(self.short()? as i16)),
            b'u' => Value::Number(i64::from(self.short()?)),
            b'I' => Value::Number(i64::from(self.long()? as i32)),
            b'i' => Value::Number(i64::from(self.long()?)),
            b'l' | b'T' => Value::Number(self.long_long()? as i64),
            b'f' => {
                self.take(4)?;
                Value::Other
            }
            b'd' => {
                self.take(8)?;
                Value::Other
            }
            b'D' => {
                self.take(5)?;
                Value::Other
            }
            b'S' | b'x' => Value::Text(String::from_utf8_lossy(self.long_bytes()?).into_owned()),
            b'F' => {
                self.table_at(depth + 1)?;
                Value::Other
            }
            b'A' => {
                let mut items = Reader::new(self.long_bytes()?);
                while items.at < items.data.len() {
                    items.value(depth + 1)?;
                }
                Value::Other
            }
            b'V' => Value::Other,
            _ => return Err(Fail::syntax("unknown field type")),
        })
    }
}

#[derive(Default)]
struct Writer(Vec<u8>);

impl Writer {
    fn method(class: u16, method: u16) -> Self {
        Self::default().short(class).short(method)
    }

    fn octet(mut self, v: u8) -> Self {
        self.0.push(v);
        self
    }

    fn short(mut self, v: u16) -> Self {
        self.0.extend_from_slice(&v.to_be_bytes());
        self
    }

    fn long(mut self, v: u32) -> Self {
        self.0.extend_from_slice(&v.to_be_bytes());
        self
    }

    fn long_long(mut self, v: u64) -> Self {
        self.0.extend_from_slice(&v.to_be_bytes());
        self
    }

    fn short_string(mut self, v: &str) -> Self {
        let bytes = &v.as_bytes()[..v.len().min(255)];
        self.0.push(bytes.len() as u8);
        self.0.extend_from_slice(bytes);
        self
    }

    fn long_bytes(self, v: &[u8]) -> Self {
        self.long(v.len() as u32).bytes(v)
    }

    fn bytes(mut self, v: &[u8]) -> Self {
        self.0.extend_from_slice(v);
        self
    }
}

/// What a queue stores for a message.
struct Content {
    exchange: String,
    routing_key: String,
    properties: Vec<u8>,
    body: Vec<u8>,
}

impl Content {
    fn encode(&self, queue: &str) -> Vec<u8> {
        const DELIVERY_MODE: u16 = 1 << 12;
        let flags = u16::from_be_bytes([self.properties[0], self.properties[1]]);
        if self.exchange.is_empty() && self.routing_key == queue && flags & !DELIVERY_MODE == 0 && !self.body.starts_with(MAGIC) {
            return self.body.clone();
        }
        Writer::default().bytes(MAGIC).short_string(&self.exchange).short_string(&self.routing_key).long_bytes(&self.properties).bytes(&self.body).0
    }

    fn decode(topic: &str, payload: &[u8]) -> Content {
        let wrapped = || -> Outcome<Content> {
            let mut r = Reader::new(&payload[MAGIC.len()..]);
            let exchange = r.short_string()?;
            let routing_key = r.short_string()?;
            let properties = r.long_bytes()?.to_vec();
            if properties.len() < 2 {
                return Err(Fail::syntax("properties"));
            }
            Ok(Content { exchange, routing_key, properties, body: r.data[r.at..].to_vec() })
        };
        if payload.starts_with(MAGIC) {
            if let Ok(content) = wrapped() {
                return content;
            }
        }
        Content { exchange: String::new(), routing_key: topic.to_string(), properties: vec![0, 0], body: payload.to_vec() }
    }
}

/// The properties the broker itself looks at.
struct Properties {
    headers: Table,
    priority: u8,
    expiration: bool,
}

fn properties(data: &[u8]) -> Outcome<Properties> {
    let mut r = Reader::new(data);
    let flags = r.short()?;
    if flags & 1 != 0 {
        return Err(Fail::syntax("property flags"));
    }
    let has = |bit: u16| flags & (1 << bit) != 0;
    let mut found = Properties { headers: Table::new(), priority: 0, expiration: has(8) };
    if has(15) {
        r.short_string()?;
    }
    if has(14) {
        r.short_string()?;
    }
    if has(13) {
        found.headers = r.table()?;
    }
    if has(12) {
        r.octet()?;
    }
    if has(11) {
        found.priority = r.octet()?.min(9);
    }
    Ok(found)
}

fn header(name: &str, value: &Value) -> Option<String> {
    let plain = |s: &str| !s.chars().any(|c| c == ',' || c == '=' || c.is_whitespace() || c.is_control());
    let text = value.text()?;
    (plain(name) && plain(&text)).then(|| format!("{name}={text}"))
}

// ---- what is shared by the connections ----

/// What AMQP knows about a queue beyond what the queue keeps.
#[derive(Clone, Default, PartialEq)]
struct Settings {
    arguments: String,
    dead_exchange: Option<String>,
    dead_key: Option<String>,
    reject_above: Option<usize>,
    temporary: bool,
}

/// A message leased for a consumer.
struct Delivery {
    token: String,
    attempt: u32,
    content: Content,
}

pub struct Amqp {
    state: Arc<State>,
    users: Option<HashMap<String, String>>,
    tls: Option<Arc<rustls::ServerConfig>>,
    /// In a cluster: where the other nodes serve AMQP.
    peers: HashMap<String, String>,
    /// True while this node serves the clients itself (in a cluster: while it leads).
    serving: AtomicBool,
    /// The sockets of the clients served here, to close them when another node takes over.
    sessions: Mutex<HashMap<u64, TcpStream>>,
    /// Exclusive queues and the connection that owns each.
    owners: Mutex<HashMap<String, u64>>,
    consumers: Mutex<HashMap<String, usize>>,
    connections: AtomicU64,
}

fn pack(text: Option<&str>) -> String {
    text.map_or_else(|| "-".to_string(), |t| format!("={}", b64_encode(t.as_bytes())))
}

fn unpack(field: &str) -> Option<String> {
    field.strip_prefix('=').and_then(b64_decode).and_then(|b| String::from_utf8(b).ok())
}

impl Settings {
    /// As kept with the queue.
    fn text(&self) -> String {
        format!(
            "amqp {} {} {} {} {}",
            pack(Some(&self.arguments)),
            pack(self.dead_exchange.as_deref()),
            pack(self.dead_key.as_deref()),
            self.reject_above.map_or_else(|| "-".to_string(), |n| n.to_string()),
            u8::from(self.temporary)
        )
    }

    fn parse(text: &str) -> Option<Settings> {
        let ["amqp", args, exchange, key, reject, temporary] = text.split(' ').collect::<Vec<_>>()[..] else { return None };
        Some(Settings {
            arguments: unpack(args).unwrap_or_default(),
            dead_exchange: unpack(exchange),
            dead_key: unpack(key),
            reject_above: reject.parse().ok(),
            temporary: temporary == "1",
        })
    }
}

/// One change of the queues or exchanges made over AMQP. In a cluster it is an entry of the replicated log, applied by
/// every node; the line protocol does not reach it.
/// The limit of a queue from its field in an operation: `!n` refuses, `n` drops, `-` none.
fn set_length(queue: &mut WorkQueue, field: &str) {
    let (max_length, reject) = crate::parse_length(field);
    queue.set_max_length(max_length);
    queue.set_reject_when_full(reject);
}

pub(crate) fn apply(state: &State, operation: &str) -> io::Result<String> {
    let words: Vec<&str> = operation.split(' ').collect();
    let bytes = |text: &str| b64_decode(text).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad AMQP operation"));
    let string = |text: &str| bytes(text).map(|b| String::from_utf8_lossy(&b).into_owned());
    let number = |text: &str| text.parse::<u64>().map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad AMQP operation"));
    // Changes a queue, if it is there, and journals what follows from it.
    let with = |name: &str, change: &mut dyn FnMut(&mut WorkQueue) -> io::Result<String>| -> io::Result<String> {
        let mut queues = state.queues.lock().unwrap();
        let Some(q) = queues.get_mut(name) else { return Ok("GONE".to_string()) };
        let reply = change(q)?;
        persist_events(state, name, q)?;
        Ok(reply)
    };
    let journal = |name: &str, line: String| state.journal(name).map_or(Ok(()), |path| journal_line(&path, &line));
    Ok(match words[..] {
        ["create", name, ttl, max_length, deliveries, settings] => {
            let mut queues = state.queues.lock().unwrap();
            if queues.contains_key(name) {
                return Ok("OK".to_string());
            }
            if queues.keys().any(|q| q.eq_ignore_ascii_case(name)) {
                return Ok("CASE".to_string());
            }
            let options = QueueOptions { max_deliveries: number(deliveries)? as u32, lease_ms: 30_000 };
            let Ok(mut queue) = WorkQueue::new(options) else { return Ok("BAD".to_string()) };
            queue.set_ttl(ttl.parse().ok());
            set_length(&mut queue, max_length);
            queue.set_client_data(Some(string(settings)?));
            journal(name, format!("Q {} {}", options.max_deliveries, options.lease_ms))?;
            if ttl != "-" || max_length != "-" {
                journal(name, format!("O {ttl} {max_length}"))?;
            }
            journal(name, format!("D {settings}"))?;
            queues.insert(name.to_string(), queue);
            "OK".to_string()
        }
        // The three below are what a portable .NET node proposes, beside the operations above.
        // A queue and the bindings of its rules in one entry: no moment with one and not the other.
        ["queue", name, ttl, max_length, deliveries, lease, dead_letter, settings, ref bindings @ ..] => {
            let text = |part: &str| if part == "-" { Ok(None) } else { string(part).map(Some) };
            {
                let mut queues = state.queues.lock().unwrap();
                if !queues.contains_key(name) {
                    if queues.keys().any(|q| q.eq_ignore_ascii_case(name)) {
                        return Ok("CASE".to_string());
                    }
                    let options = QueueOptions { max_deliveries: number(deliveries)? as u32, lease_ms: number(lease)? };
                    let Ok(mut queue) = WorkQueue::new(options) else { return Ok("BAD".to_string()) };
                    queue.set_ttl(ttl.parse().ok());
                    set_length(&mut queue, max_length);
                    queue.set_client_data(text(settings)?);
                    journal(name, format!("Q {} {}", options.max_deliveries, options.lease_ms))?;
                    if let Some(topic) = text(dead_letter)? {
                        journal(name, format!("Q {} {} {topic}", options.max_deliveries, options.lease_ms))?;
                        state.dead_letter_topics.lock().unwrap().insert(name.to_string(), topic);
                    }
                    if ttl != "-" || max_length != "-" {
                        journal(name, format!("O {ttl} {max_length}"))?;
                    }
                    if settings != "-" {
                        journal(name, format!("D {settings}"))?;
                    }
                    queues.insert(name.to_string(), queue);
                }
            }
            let mut exchanges = state.exchanges.lock().unwrap();
            for binding in bindings {
                let [exchange, kind, pattern] = binding.split(':').collect::<Vec<_>>()[..] else { return Ok("BAD".to_string()) };
                exchanges.declare(exchange, kind)?;
                if let Err(why) = exchanges.bind(exchange, name, &string(pattern)?)? {
                    return Ok(format!("ERR {why}"));
                }
            }
            "OK".to_string()
        }
        ["put", name, priority, topic, key, payload] => {
            let key = if key == "-" { None } else { Some(string(key)?) };
            if state.queues.lock().unwrap().get(name).is_some_and(|q| q.is_full()) {
                return Ok("FULL".to_string());
            }
            match enqueue(state, name, &string(topic)?, &bytes(payload)?, number(priority)? as u8, key.as_deref())? {
                Some(offset) => format!("OK {offset}"),
                None => "GONE".to_string(),
            }
        }
        ["route", exchange, routing_key, priority, key, payload] => {
            let routing_key = string(routing_key)?;
            let key = if key == "-" { None } else { Some(string(key)?) };
            let (payload, priority) = (bytes(payload)?, number(priority)? as u8);
            let Some(queues) = state.exchanges.lock().unwrap().route(exchange, &routing_key) else { return Ok("GONE".to_string()) };
            let mut delivered = 0;
            for queue in queues {
                if enqueue(state, &queue, &routing_key, &payload, priority, key.as_deref())?.is_some() {
                    delivered += 1;
                }
            }
            format!("OK {delivered}")
        }
        ["delete", name] => {
            let existed = state.queues.lock().unwrap().remove(name).is_some();
            if let Some(path) = state.journal(name) {
                match std::fs::remove_file(path) {
                    Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                    _ => {}
                }
            }
            state.dead_letter_topics.lock().unwrap().remove(name);
            state.exchanges.lock().unwrap().remove_destination(name)?;
            if existed { "OK" } else { "GONE" }.to_string()
        }
        ["enqueue", name, priority, payload] => {
            // The topic is the queue itself: any routing key is allowed, also one that no topic name could hold.
            enqueue(state, name, name, &bytes(payload)?, number(priority)? as u8, None)?;
            "OK".to_string()
        }
        ["lease", name, max] => {
            let max = number(max)? as usize;
            with(name, &mut |q| {
                let leases = q.dequeue_for(now_ms(), max, NO_EXPIRY_MS);
                let lines: Vec<String> = leases
                    .iter()
                    .map(|l| format!("{} {} {} {}", l.token, l.attempt, l.message.topic, b64_encode(&l.message.payload)))
                    .collect();
                Ok(lines.join("\n"))
            })?
        }
        ["ack", name, token] => with(name, &mut |q| {
            let offset = q.lease_offset(token);
            if let (true, Some(offset)) = (q.ack(token), offset) {
                journal(name, format!("A {offset}"))?;
            }
            Ok("OK".to_string())
        })?,
        ["requeue", name, token] => with(name, &mut |q| {
            q.nack(now_ms(), token, 0);
            Ok("OK".to_string())
        })?,
        ["reject", name, token] => with(name, &mut |q| {
            q.reject(token);
            Ok("OK".to_string())
        })?,
        ["release", name] => with(name, &mut |q| Ok(q.release_held(now_ms()).to_string()))?,
        ["purge", name] => with(name, &mut |q| {
            let offsets = q.purge();
            for offset in &offsets {
                journal(name, format!("A {offset}"))?;
            }
            Ok(offsets.len().to_string())
        })?,
        ["drop", name, offsets] => {
            let offsets: Vec<u64> = offsets.split(',').map(number).collect::<io::Result<_>>()?;
            with(name, &mut |q| {
                q.drop_dead(&offsets);
                for offset in &offsets {
                    journal(name, format!("A {offset}"))?;
                }
                Ok("OK".to_string())
            })?
        }
        ["xdeclare", name, kind] => {
            state.exchanges.lock().unwrap().declare(name, kind)?;
            "OK".to_string()
        }
        ["xdelete", name] => {
            state.exchanges.lock().unwrap().remove(name)?;
            "OK".to_string()
        }
        ["xbind", exchange, destination, pattern] => {
            let bound = state.exchanges.lock().unwrap().bind(exchange, destination, &string(pattern)?)?;
            match bound {
                Ok(_) => "OK".to_string(),
                Err(why) => format!("ERR {why}"),
            }
        }
        ["xunbind", exchange, destination, pattern] => {
            state.exchanges.lock().unwrap().unbind(exchange, destination, &string(pattern)?)?;
            "OK".to_string()
        }
        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "unknown AMQP operation")),
    })
}

impl Amqp {
    /// `users` is name to password hash; None accepts any name.
    pub fn open(
        state: Arc<State>,
        users: Option<HashMap<String, String>>,
        tls: Option<Arc<rustls::ServerConfig>>,
        peers: HashMap<String, String>,
    ) -> io::Result<Arc<Self>> {
        let amqp = Arc::new(Self {
            state,
            users,
            tls,
            peers,
            serving: AtomicBool::new(false),
            sessions: Mutex::new(HashMap::new()),
            owners: Mutex::new(HashMap::new()),
            consumers: Mutex::new(HashMap::new()),
            connections: AtomicU64::new(0),
        });
        // A cluster node does it when it becomes the leader.
        if amqp.state.cluster.get().is_none() {
            amqp.begin_serving()?;
        }
        Ok(amqp)
    }

    fn op(&self, operation: String) -> io::Result<String> {
        match self.state.cluster.get() {
            None => apply(&self.state, &operation),
            Some(cluster) if cluster.is_mixed() => Err(io::Error::other("queues and exchanges need every .NET node of the cluster to be Portable")),
            Some(cluster) => cluster.execute(format!("AQ {} {operation}", now_ms())).map_err(|e| io::Error::other(e.reply())),
        }
    }

    fn settings(&self, queue: &str) -> Option<Settings> {
        self.state.queues.lock().unwrap().get(queue).and_then(|q| q.client_data()).and_then(Settings::parse)
    }

    fn all_settings(&self) -> Vec<(String, Settings)> {
        let queues = self.state.queues.lock().unwrap();
        queues.iter().filter_map(|(n, q)| q.client_data().and_then(Settings::parse).map(|s| (n.clone(), s))).collect()
    }

    /// Declares what is built in and takes over the queues from whoever served them before.
    fn begin_serving(&self) -> io::Result<()> {
        for (name, kind) in [("amq.direct", "direct"), ("amq.fanout", "fanout"), ("amq.topic", "words"), ("amq.headers", "headers")] {
            self.op(format!("xdeclare {name} {kind}"))?;
        }
        self.owners.lock().unwrap().clear();
        self.consumers.lock().unwrap().clear();
        for (name, settings) in self.all_settings() {
            // Exclusive and auto-delete queues do not outlive the connections; unacknowledged messages go back.
            if settings.temporary {
                self.op(format!("delete {name}"))?;
            } else if self.state.cluster.get().is_some() {
                self.op(format!("release {name}"))?;
            }
        }
        self.serving.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Follows the leadership of the cluster.
    fn supervise(&self) -> io::Result<()> {
        let Some(cluster) = self.state.cluster.get() else { return Ok(()) };
        let (leader, serving) = (cluster.is_leader(), self.serving.load(Ordering::SeqCst));
        if leader && !serving {
            self.begin_serving()?;
        } else if !leader && serving {
            // Another node serves now: the clients here connect again.
            self.serving.store(false, Ordering::SeqCst);
            for socket in self.sessions.lock().unwrap().values() {
                let _ = socket.shutdown(Shutdown::Both);
            }
        }
        Ok(())
    }

    /// A node that is not the leader copies the bytes both ways: the leader does TLS and the login.
    fn pass_on(&self, client: TcpStream) -> io::Result<()> {
        let Some(cluster) = self.state.cluster.get() else { return Ok(()) };
        let (me, leader) = cluster.who();
        let Some(address) = leader.filter(|l| *l != me).and_then(|l| self.peers.get(&l).cloned()) else { return Ok(()) };
        let peer = TcpStream::connect(address)?;
        peer.set_nodelay(true)?;
        client.set_nodelay(true)?;
        let (mut from_client, mut to_peer) = (client.try_clone()?, peer.try_clone()?);
        let up = thread::spawn(move || {
            let _ = io::copy(&mut from_client, &mut to_peer);
            let _ = to_peer.shutdown(Shutdown::Both);
            let _ = from_client.shutdown(Shutdown::Both);
        });
        let (mut from_peer, mut to_client) = (peer, client);
        let _ = io::copy(&mut from_peer, &mut to_client);
        let _ = to_client.shutdown(Shutdown::Both);
        let _ = from_peer.shutdown(Shutdown::Both);
        let _ = up.join();
        Ok(())
    }

    pub fn serve(self: Arc<Self>, listener: TcpListener) {
        let forwarder = Arc::clone(&self);
        thread::spawn(move || loop {
            thread::sleep(Duration::from_millis(50));
            // An error here is a leadership that moved or a queue that went away: tried again at the next turn.
            if let Err(e) = forwarder.supervise().and_then(|()| forwarder.forward_dead_letters()) {
                eprintln!("amqp: {e}");
            }
        });
        let open = Arc::new(AtomicUsize::new(0));
        let mut number = 0u64;
        for stream in listener.incoming().flatten() {
            let Some(slot) = crate::Slot::take(&open, self.state.max_connections) else { continue };
            let amqp = Arc::clone(&self);
            number += 1;
            let session = number;
            thread::spawn(move || {
                let _ = if amqp.serving.load(Ordering::SeqCst) { amqp.run_served(session, stream) } else { amqp.pass_on(stream) };
                drop(slot);
            });
        }
    }

    /// Serves a client here, keeping its socket so that it can be closed when this node stops leading.
    fn run_served(self: Arc<Self>, session: u64, stream: TcpStream) -> io::Result<()> {
        self.sessions.lock().unwrap().insert(session, stream.try_clone()?);
        // The leadership may have gone between the check and the insert: the supervisor would not see this socket.
        if !self.serving.load(Ordering::SeqCst) {
            let _ = stream.shutdown(Shutdown::Both);
        }
        let done = Connection::run(Arc::clone(&self), stream);
        self.sessions.lock().unwrap().remove(&session);
        done
    }

    fn delete_queue(&self, name: &str) -> io::Result<bool> {
        let existed = self.op(format!("delete {name}"))? == "OK";
        self.owners.lock().unwrap().remove(name);
        self.consumers.lock().unwrap().remove(name);
        Ok(existed)
    }

    /// The queues a publish reaches. The default exchange reaches the queue named by the routing key.
    fn route(&self, exchange: &str, routing_key: &str, headers: &Table) -> Outcome<Vec<String>> {
        if exchange.is_empty() {
            let exists = self.state.queues.lock().unwrap().contains_key(routing_key);
            return Ok(if exists { vec![routing_key.to_string()] } else { Vec::new() });
        }
        let exchanges = self.state.exchanges.lock().unwrap();
        let by_headers = exchanges.kind(exchange) == Some("headers");
        let key = if by_headers {
            headers.iter().filter_map(|(n, v)| header(n, v)).collect::<Vec<_>>().join(",")
        } else {
            routing_key.to_string()
        };
        let queues = exchanges.route(exchange, &key).ok_or_else(|| Fail::not_found(format!("no exchange '{exchange}'")))?;
        Ok(queues.into_iter().collect())
    }

    /// Copies a message into each queue. False when a full queue refused it (`reject-publish`).
    fn deliver(&self, queues: &[String], content: &Content, priority: u8) -> io::Result<bool> {
        let mut taken = true;
        for name in queues {
            let limit = self.settings(name).and_then(|s| s.reject_above);
            if limit.is_some_and(|max| self.state.queues.lock().unwrap().get(name).is_some_and(|q| q.stats().ready >= max)) {
                taken = false;
                continue;
            }
            self.op(format!("enqueue {name} {priority} {}", b64_encode(&content.encode(name))))?;
        }
        Ok(taken)
    }

    /// Sends the dead letters of the queues that have a dead-letter exchange through that exchange.
    fn forward_dead_letters(&self) -> io::Result<()> {
        if !self.serving.load(Ordering::SeqCst) {
            return Ok(());
        }
        for (name, settings) in self.all_settings() {
            let Some(exchange) = settings.dead_exchange.clone() else { continue };
            // Expiry and length limit, also when nobody reads.
            if self.state.queues.lock().unwrap().get(&name).is_some_and(|q| q.expiry_due(now_ms())) {
                self.op(format!("lease {name} 0"))?;
            }
            let dead: Vec<_> = self.state.queues.lock().unwrap().get(&name).map_or_else(Vec::new, |q| q.dead_letters().iter().take(100).cloned().collect());
            for message in &dead {
                let mut content = Content::decode(&message.topic, &message.payload);
                content.exchange = exchange.clone();
                if let Some(key) = &settings.dead_key {
                    content.routing_key = key.clone();
                } else if content.routing_key.is_empty() {
                    content.routing_key = name.clone();
                }
                let Ok(found) = properties(&content.properties) else { continue };
                // An exchange that went away: as in RabbitMQ, the message is dropped.
                if let Ok(queues) = self.route(&exchange, &content.routing_key, &found.headers) {
                    self.deliver(&queues, &content, message.priority)?;
                }
            }
            // Only now: a node that fails in between sends them again.
            if !dead.is_empty() {
                self.op(format!("drop {name} {}", dead.iter().map(|m| m.offset.to_string()).collect::<Vec<_>>().join(",")))?;
            }
        }
        Ok(())
    }

    fn ready(&self, name: &str) -> usize {
        self.state.queues.lock().unwrap().get(name).map_or(0, |q| q.stats().ready)
    }
}

// ---- one connection ----

struct Frame {
    kind: u8,
    channel: u16,
    payload: Vec<u8>,
}

fn read_frame(reader: &mut impl Read) -> io::Result<Frame> {
    let invalid = |text| io::Error::new(io::ErrorKind::InvalidData, text);
    let mut head = [0u8; 7];
    reader.read_exact(&mut head)?;
    let size = u32::from_be_bytes([head[3], head[4], head[5], head[6]]) as usize;
    if size > FRAME_MAX - 8 {
        return Err(invalid("frame too large"));
    }
    let mut payload = vec![0; size + 1];
    reader.read_exact(&mut payload)?;
    if payload.pop() != Some(END) {
        return Err(invalid("missing frame end"));
    }
    Ok(Frame { kind: head[0], channel: u16::from_be_bytes([head[1], head[2]]), payload })
}

#[derive(Clone)]
struct Consumer {
    queue: String,
    no_ack: bool,
    unacked: usize,
}

struct Unacked {
    queue: String,
    token: String,
    consumer: Option<String>,
}

struct Publishing {
    exchange: String,
    routing_key: String,
    mandatory: bool,
    properties: Option<Vec<u8>>,
    size: u64,
    body: Vec<u8>,
}

#[derive(Default)]
struct Channel {
    consumers: BTreeMap<String, Consumer>,
    unacked: BTreeMap<u64, Unacked>,
    delivery_tag: u64,
    publish_tag: u64,
    prefetch: usize,
    confirm: bool,
    closing: bool,
    publishing: Option<Publishing>,
    last_queue: String,
}

#[derive(Clone, Copy)]
enum Settle {
    Ack,
    Requeue,
    Reject,
}

struct Connection {
    amqp: Arc<Amqp>,
    id: u64,
    channels: BTreeMap<u16, Channel>,
    auto_delete: HashSet<String>,
    out: Vec<u8>,
    closing: bool,
    turn: usize,
    tags: u64,
}

impl Connection {
    fn run(amqp: Arc<Amqp>, stream: TcpStream) -> io::Result<()> {
        stream.set_write_timeout(Some(Duration::from_secs(30)))?; // a client that does not read is dropped
        stream.set_nodelay(true)?;
        let socket = stream.try_clone()?;
        let (reader, mut writer): (mqtt::ConnReader, Box<dyn Write>) = match amqp.tls.clone() {
            None => (mqtt::ConnReader::Plain(stream.try_clone()?), Box::new(stream)),
            Some(config) => {
                let read_socket = stream.try_clone()?;
                let link = Arc::new(mqtt_tls::Link::new(config, stream)?);
                (mqtt::ConnReader::Tls(mqtt_tls::LinkReader::new(Arc::clone(&link), read_socket)), Box::new(TlsWriter(link)))
            }
        };
        reader.set_timeout(Some(Duration::from_secs(10)));
        let mut reader = BufReader::new(reader);
        let id = amqp.connections.fetch_add(1, Ordering::Relaxed);
        let mut connection = Connection { amqp, id, channels: BTreeMap::new(), auto_delete: HashSet::new(), out: Vec::new(), closing: false, turn: 0, tags: 0 };
        if !connection.open(&mut reader, &mut writer)? {
            return Ok(());
        }
        reader.get_ref().set_timeout(Some(Duration::from_secs(u64::from(HEARTBEAT_SECONDS) * 3)));
        let (sender, frames) = mpsc::sync_channel::<Frame>(256);
        let reading = thread::spawn(move || {
            while let Ok(frame) = read_frame(&mut reader) {
                if sender.send(frame).is_err() {
                    break;
                }
            }
        });
        let result = connection.serve(&frames, &mut writer);
        let released = connection.release();
        let _ = connection.flush(&mut writer);
        let _ = socket.shutdown(Shutdown::Both);
        drop(frames);
        let _ = reading.join();
        result.and(released)
    }

    fn serve(&mut self, frames: &mpsc::Receiver<Frame>, writer: &mut impl Write) -> io::Result<()> {
        let mut last_sent = Instant::now();
        let mut waiting: Option<Frame> = None;
        loop {
            let mut busy = false;
            let mut gone = false;
            for _ in 0..100 {
                let frame = match waiting.take() {
                    Some(frame) => frame,
                    None => match frames.try_recv() {
                        Ok(frame) => frame,
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            gone = true;
                            break;
                        }
                    },
                };
                busy = true;
                if !self.handle(frame) {
                    // What the last frame answers is sent after `release`: a client told that the connection
                    // is closed finds its exclusive queues gone.
                    return Ok(());
                }
            }
            if !self.closing {
                busy |= self.dispatch()?;
            }
            if !self.out.is_empty() {
                last_sent = Instant::now();
            } else if last_sent.elapsed() > Duration::from_secs(u64::from(HEARTBEAT_SECONDS) / 2) {
                self.send(HEARTBEAT, 0, &[]);
                last_sent = Instant::now();
            }
            self.flush(writer)?;
            if gone {
                return Ok(());
            }
            if busy {
                continue;
            }
            // With consumers, look at the queues again shortly; otherwise wait for the client.
            let nap = if self.channels.values().any(|c| !c.consumers.is_empty()) { 5 } else { 1000 };
            match frames.recv_timeout(Duration::from_millis(nap)) {
                Ok(frame) => waiting = Some(frame),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            }
        }
    }

    fn send(&mut self, kind: u8, channel: u16, payload: &[u8]) {
        let frame = Writer::default().octet(kind).short(channel).long_bytes(payload).octet(END);
        self.out.extend_from_slice(&frame.0);
    }

    fn method(&mut self, channel: u16, method: Writer) {
        self.send(METHOD, channel, &method.0);
    }

    fn content(&mut self, channel: u16, content: &Content) {
        let head = Writer::default().short(60).short(0).long_long(content.body.len() as u64).bytes(&content.properties);
        self.send(HEADER, channel, &head.0);
        for part in content.body.chunks(FRAME_MAX - 8) {
            self.send(BODY, channel, part);
        }
    }

    fn flush(&mut self, writer: &mut impl Write) -> io::Result<()> {
        if !self.out.is_empty() {
            writer.write_all(&self.out)?;
            writer.flush()?;
            self.out.clear();
        }
        Ok(())
    }

    fn open(&mut self, reader: &mut impl Read, writer: &mut impl Write) -> io::Result<bool> {
        const PROTOCOL: &[u8] = b"AMQP\0\0\x09\x01";
        let mut head = [0u8; 8];
        reader.read_exact(&mut head)?;
        if head != PROTOCOL {
            writer.write_all(PROTOCOL)?;
            return Ok(false);
        }
        let text = |t: Writer, name: &str, value: &str| t.short_string(name).octet(b'S').long_bytes(value.as_bytes());
        let mut capabilities = Writer::default();
        for name in ["publisher_confirms", "basic.nack", "consumer_cancel_notify", "exchange_exchange_bindings", "authentication_failure_close"] {
            capabilities = capabilities.short_string(name).octet(b't').octet(1);
        }
        let properties = text(Writer::default(), "product", "MACBETH").short_string("capabilities").octet(b'F').long_bytes(&capabilities.0);
        let start = Writer::method(10, 10).octet(0).octet(9).long_bytes(&properties.0).long_bytes(b"PLAIN").long_bytes(b"en_US");
        self.method(0, start);
        self.flush(writer)?;

        let expect = |reader: &mut dyn Read, method: u16| -> io::Result<Vec<u8>> {
            let mut reader = reader;
            loop {
                let frame = read_frame(&mut reader)?;
                if frame.kind == HEARTBEAT {
                    continue;
                }
                let expected = Writer::method(10, method).0;
                if frame.kind != METHOD || frame.channel != 0 || !frame.payload.starts_with(&expected) {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected method"));
                }
                return Ok(frame.payload[4..].to_vec());
            }
        };
        let reply = expect(reader, 11)?;
        let login = || -> Outcome<bool> {
            let mut r = Reader::new(&reply);
            r.table()?;
            let mechanism = r.short_string()?;
            let response = String::from_utf8_lossy(r.long_bytes()?).into_owned();
            let Some(users) = &self.amqp.users else { return Ok(mechanism == "PLAIN") };
            let parts: Vec<&str> = response.split('\0').collect();
            Ok(mechanism == "PLAIN"
                && matches!(parts[..], [_, user, password] if users.get(user).is_some_and(|hash| macbeth_core::password::verify(password, hash))))
        };
        if !login().unwrap_or(false) {
            let refusal = Writer::method(10, 50).short(403).short_string("ACCESS_REFUSED - login was refused").short(0).short(0);
            self.method(0, refusal);
            self.flush(writer)?;
            return Ok(false);
        }
        self.method(0, Writer::method(10, 30).short(CHANNEL_MAX).long(FRAME_MAX as u32).short(HEARTBEAT_SECONDS));
        self.flush(writer)?;
        expect(reader, 31)?;
        expect(reader, 40)?;
        self.method(0, Writer::method(10, 41).short_string(""));
        self.flush(writer)?;
        Ok(true)
    }

    /// Everything this connection held goes back.
    fn release(&mut self) -> io::Result<()> {
        let channels = std::mem::take(&mut self.channels);
        for mut channel in channels.into_values() {
            self.close(&mut channel)?;
        }
        let mine: Vec<String> = self.amqp.owners.lock().unwrap().iter().filter(|(_, &id)| id == self.id).map(|(q, _)| q.clone()).collect();
        for queue in mine {
            self.amqp.delete_queue(&queue)?;
        }
        Ok(())
    }

    /// Cancels the consumers of a channel and gives back what it did not acknowledge.
    fn close(&mut self, channel: &mut Channel) -> io::Result<()> {
        // Latest first: each one goes to the front of the queue.
        for unacked in std::mem::take(&mut channel.unacked).into_values().rev() {
            self.settle_one(&unacked, Settle::Requeue)?;
        }
        for tag in channel.consumers.keys().cloned().collect::<Vec<_>>() {
            self.cancel(channel, &tag)?;
        }
        Ok(())
    }

    fn cancel(&mut self, channel: &mut Channel, tag: &str) -> io::Result<()> {
        let Some(consumer) = channel.consumers.remove(tag) else { return Ok(()) };
        let left = {
            let mut consumers = self.amqp.consumers.lock().unwrap();
            let count = consumers.entry(consumer.queue.clone()).or_insert(0);
            *count = count.saturating_sub(1);
            *count
        };
        if left == 0 && self.auto_delete.contains(&consumer.queue) {
            self.amqp.delete_queue(&consumer.queue)?;
        }
        Ok(())
    }

    fn settle_one(&self, unacked: &Unacked, how: Settle) -> io::Result<()> {
        let operation = match how {
            Settle::Ack => "ack",
            Settle::Requeue => "requeue",
            Settle::Reject => "reject",
        };
        self.amqp.op(format!("{operation} {} {}", unacked.queue, unacked.token)).map(drop)
    }

    /// Settles one delivery, or all up to it; tag 0 with multiple means all.
    fn settle(&mut self, channel: &mut Channel, tag: u64, multiple: bool, how: Settle) -> Outcome<()> {
        let mut tags: Vec<u64> = if multiple {
            channel.unacked.keys().copied().filter(|&t| tag == 0 || t <= tag).collect()
        } else if channel.unacked.contains_key(&tag) {
            vec![tag]
        } else {
            return Err(Fail::precondition(format!("unknown delivery tag {tag}")));
        };
        if matches!(how, Settle::Requeue) {
            tags.reverse();
        }
        for tag in tags {
            let Some(unacked) = channel.unacked.remove(&tag) else { continue };
            if let Some(consumer) = unacked.consumer.as_ref().and_then(|c| channel.consumers.get_mut(c)) {
                consumer.unacked = consumer.unacked.saturating_sub(1);
            }
            self.settle_one(&unacked, how)?;
        }
        Ok(())
    }

    /// Takes leases without time limit: token, attempt, topic and payload of each; None when the queue is gone.
    fn lease(&self, name: &str, max: usize) -> io::Result<Option<Vec<Delivery>>> {
        // In a cluster each dequeue is written to the replicated log: only when there is something to do.
        match self.amqp.state.queues.lock().unwrap().get(name) {
            None => return Ok(None),
            Some(q) if !q.has_due(now_ms()) => return Ok(Some(Vec::new())),
            Some(_) => {}
        }
        let reply = self.amqp.op(format!("lease {name} {max}"))?;
        if reply == "GONE" {
            return Ok(None);
        }
        let parsed = reply.lines().filter_map(|line| {
            let [token, attempt, topic, payload] = line.split(' ').collect::<Vec<_>>()[..] else { return None };
            Some(Delivery { token: token.to_string(), attempt: attempt.parse().ok()?, content: Content::decode(topic, &b64_decode(payload)?) })
        });
        Ok(Some(parsed.collect()))
    }

    /// Gives each consumer what its prefetch allows. True when something was delivered.
    fn dispatch(&mut self) -> io::Result<bool> {
        let consumers: Vec<(u16, String)> = self
            .channels
            .iter()
            .filter(|(_, c)| !c.closing)
            .flat_map(|(&n, c)| c.consumers.keys().map(move |tag| (n, tag.clone())))
            .collect();
        self.turn = self.turn.wrapping_add(1);
        let mut delivered = false;
        for i in 0..consumers.len() {
            if self.out.len() >= 1024 * 1024 {
                break;
            }
            let (number, tag) = &consumers[(i + self.turn) % consumers.len()];
            let Some(mut channel) = self.channels.remove(number) else { continue };
            let Some(consumer) = channel.consumers.get(tag).cloned() else {
                self.channels.insert(*number, channel);
                continue;
            };
            let room = if consumer.no_ack || channel.prefetch == 0 { BATCH } else { BATCH.min(channel.prefetch.saturating_sub(consumer.unacked)) };
            let leases = self.lease(&consumer.queue, room)?;
            match leases {
                None => {
                    self.cancel(&mut channel, tag)?;
                    self.method(*number, Writer::method(60, 30).short_string(tag).octet(1));
                }
                Some(leases) => {
                    for lease in leases {
                        delivered = true;
                        let content = lease.content;
                        channel.delivery_tag += 1;
                        let delivery = channel.delivery_tag;
                        let method = Writer::method(60, 60)
                            .short_string(tag)
                            .long_long(delivery)
                            .octet(u8::from(lease.attempt > 1))
                            .short_string(&content.exchange)
                            .short_string(&content.routing_key);
                        self.method(*number, method);
                        self.content(*number, &content);
                        let unacked = Unacked { queue: consumer.queue.clone(), token: lease.token, consumer: Some(tag.clone()) };
                        if consumer.no_ack {
                            self.settle_one(&unacked, Settle::Ack)?;
                        } else {
                            if let Some(c) = channel.consumers.get_mut(tag) {
                                c.unacked += 1;
                            }
                            channel.unacked.insert(delivery, unacked);
                        }
                    }
                }
            }
            self.channels.insert(*number, channel);
        }
        Ok(delivered)
    }

    /// False ends the connection.
    fn handle(&mut self, frame: Frame) -> bool {
        if frame.kind == HEARTBEAT {
            return true;
        }
        let (class, method) = if frame.kind == METHOD && frame.payload.len() >= 4 {
            (u16::from_be_bytes([frame.payload[0], frame.payload[1]]), u16::from_be_bytes([frame.payload[2], frame.payload[3]]))
        } else {
            (0, 0)
        };
        if frame.channel == 0 {
            if class != 10 {
                self.fail(0, Fail::connection(503, "COMMAND_INVALID"), class, method);
                return true;
            }
            if method == 50 {
                self.method(0, Writer::method(10, 51));
            }
            return !matches!(method, 50 | 51);
        }
        if self.closing {
            return true;
        }
        if class == 20 && method == 10 {
            if frame.channel > CHANNEL_MAX || self.channels.contains_key(&frame.channel) {
                self.fail(0, Fail::connection(504, "CHANNEL_ERROR"), class, method);
            } else {
                self.channels.insert(frame.channel, Channel::default());
                self.method(frame.channel, Writer::method(20, 11).long_bytes(&[]));
            }
            return true;
        }
        // Taken out while it works, so that it and the connection can change together.
        let Some(mut channel) = self.channels.remove(&frame.channel) else {
            self.fail(0, Fail::connection(504, "CHANNEL_ERROR - channel is not open"), class, method);
            return true;
        };
        if channel.closing {
            if class == 20 && method == 41 {
                return true;
            }
            if class == 20 && method == 40 {
                self.method(frame.channel, Writer::method(20, 41));
            }
            self.channels.insert(frame.channel, channel);
            return true;
        }
        let result = if frame.kind != METHOD {
            self.on_content(frame.channel, &mut channel, &frame)
        } else if channel.publishing.is_some() {
            Err(Fail::connection(505, "UNEXPECTED_FRAME"))
        } else {
            let mut reader = Reader::new(frame.payload.get(4..).unwrap_or_default());
            self.on_method(frame.channel, &mut channel, class, method, &mut reader)
        };
        let keep = !(class == 20 && method == 40 && result.is_ok());
        let failure = result.err();
        if let Some(fail) = &failure {
            if !fail.connection {
                if let Err(e) = self.close(&mut channel) {
                    eprintln!("amqp: {e}");
                }
                channel.closing = true;
            }
        }
        if keep {
            self.channels.insert(frame.channel, channel);
        }
        if let Some(fail) = failure {
            self.fail(frame.channel, fail, class, method);
        }
        true
    }

    fn fail(&mut self, channel: u16, fail: Fail, class: u16, method: u16) {
        let connection = fail.connection || channel == 0;
        let (number, close) = if connection { (0, 10) } else { (channel, 20) };
        let close_method = if connection { 50 } else { 40 };
        self.closing |= connection;
        self.method(number, Writer::method(close, close_method).short(fail.code).short_string(&fail.text).short(class).short(method));
    }

    fn on_content(&mut self, number: u16, channel: &mut Channel, frame: &Frame) -> Outcome<()> {
        let unexpected = || Fail::connection(505, "UNEXPECTED_FRAME");
        let publishing = channel.publishing.as_mut().ok_or_else(unexpected)?;
        if frame.kind == HEADER && publishing.properties.is_none() {
            let mut r = Reader::new(&frame.payload);
            r.short()?;
            r.short()?;
            publishing.size = r.long_long()?;
            let limit = if self.amqp.state.cluster.get().is_some() { MAX_REPLICATED_MESSAGE } else { MAX_MESSAGE };
            if publishing.size > limit {
                return Err(Fail::channel(311, "CONTENT_TOO_LARGE"));
            }
            publishing.properties = Some(frame.payload[r.at..].to_vec());
        } else if frame.kind == BODY && publishing.properties.is_some() && (publishing.body.len() + frame.payload.len()) as u64 <= publishing.size {
            publishing.body.extend_from_slice(&frame.payload);
        } else {
            return Err(unexpected());
        }
        if (publishing.body.len() as u64) < publishing.size {
            return Ok(());
        }
        let Some(Publishing { exchange, routing_key, mandatory, properties: Some(raw), body, .. }) = channel.publishing.take() else { return Ok(()) };
        let found = properties(&raw)?;
        if found.expiration {
            return Err(Fail::not_implemented("per-message expiration: use x-message-ttl on the queue"));
        }
        if channel.confirm {
            channel.publish_tag += 1;
        }
        let queues = self.amqp.route(&exchange, &routing_key, &found.headers)?;
        let content = Content { exchange, routing_key, properties: raw, body };
        let taken = self.amqp.deliver(&queues, &content, found.priority)?;
        if queues.is_empty() && mandatory {
            let returned = Writer::method(60, 50).short(312).short_string("NO_ROUTE").short_string(&content.exchange).short_string(&content.routing_key);
            self.method(number, returned);
            self.content(number, &content);
        }
        if channel.confirm {
            let method = if taken { 80 } else { 120 };
            self.method(number, Writer::method(60, method).long_long(channel.publish_tag).octet(0));
        }
        Ok(())
    }

    /// The queue must exist and not be exclusive to another connection.
    fn check(&self, name: &str) -> Outcome<()> {
        if !self.amqp.state.queues.lock().unwrap().contains_key(name) {
            return Err(Fail::not_found(format!("no queue '{name}'")));
        }
        if self.amqp.owners.lock().unwrap().get(name).is_some_and(|&id| id != self.id) {
            return Err(Fail::channel(405, format!("RESOURCE_LOCKED - queue '{name}' is exclusive to another connection")));
        }
        Ok(())
    }

    fn consumers_of(&self, queue: &str) -> usize {
        self.amqp.consumers.lock().unwrap().get(queue).copied().unwrap_or(0)
    }

    fn kind_of(&self, exchange: &str) -> Option<String> {
        self.amqp.state.exchanges.lock().unwrap().kind(exchange).map(str::to_string)
    }

    fn new_name(&mut self) -> String {
        self.tags += 1;
        format!("{:x}-{}-{}", now_ms(), self.id, self.tags)
    }

    fn on_method(&mut self, number: u16, channel: &mut Channel, class: u16, method: u16, m: &mut Reader) -> Outcome<()> {
        let name_or_last = |name: String, channel: &Channel| if name.is_empty() { channel.last_queue.clone() } else { name };
        match (class, method) {
            (20, 20) => {
                let active = m.octet()?;
                self.method(number, Writer::method(20, 21).octet(active));
            }
            (20, 40) => {
                self.close(channel)?;
                self.method(number, Writer::method(20, 41));
            }
            (40, 10) => self.declare_exchange(number, m)?,
            (40, 20) => {
                m.short()?;
                let name = m.short_string()?;
                let bits = m.octet()?;
                if name.is_empty() || name.starts_with("amq.") {
                    return Err(Fail::refused("the exchange is built in"));
                }
                {
                    let exchanges = self.amqp.state.exchanges.lock().unwrap();
                    if bits & 1 != 0 && exchanges.has_bindings(&name) {
                        return Err(Fail::precondition("the exchange is in use"));
                    }
                }
                self.amqp.op(format!("xdelete {name}"))?;
                if bits & 2 == 0 {
                    self.method(number, Writer::method(40, 21));
                }
            }
            (40, 30 | 40) => {
                m.short()?;
                let destination = m.short_string()?;
                let source = m.short_string()?;
                let key = m.short_string()?;
                let no_wait = m.octet()? & 1 != 0;
                let arguments = m.table()?;
                self.binding(&source, &format!("x:{destination}"), &key, &arguments, method == 30)?;
                if !no_wait {
                    self.method(number, Writer::method(40, if method == 30 { 31 } else { 51 }));
                }
            }
            (50, 10) => self.declare_queue(number, channel, m)?,
            (50, 20) => {
                m.short()?;
                let queue = name_or_last(m.short_string()?, channel);
                let exchange = m.short_string()?;
                let key = m.short_string()?;
                let no_wait = m.octet()? & 1 != 0;
                let arguments = m.table()?;
                self.check(&queue)?;
                self.binding(&exchange, &queue, &key, &arguments, true)?;
                if !no_wait {
                    self.method(number, Writer::method(50, 21));
                }
            }
            (50, 50) => {
                m.short()?;
                let queue = name_or_last(m.short_string()?, channel);
                let exchange = m.short_string()?;
                let key = m.short_string()?;
                let arguments = m.table()?;
                self.check(&queue)?;
                self.binding(&exchange, &queue, &key, &arguments, false)?;
                self.method(number, Writer::method(50, 51));
            }
            (50, 30) => {
                m.short()?;
                let name = name_or_last(m.short_string()?, channel);
                let no_wait = m.octet()? & 1 != 0;
                self.check(&name)?;
                let gone: u32 = self.amqp.op(format!("purge {name}"))?.parse().unwrap_or(0);
                if !no_wait {
                    self.method(number, Writer::method(50, 31).long(gone));
                }
            }
            (50, 40) => {
                m.short()?;
                let name = name_or_last(m.short_string()?, channel);
                let bits = m.octet()?;
                let mut count = 0;
                let exists = self.amqp.state.queues.lock().unwrap().contains_key(&name);
                if exists {
                    self.check(&name)?;
                    count = self.amqp.ready(&name);
                    if bits & 1 != 0 && self.consumers_of(&name) > 0 {
                        return Err(Fail::precondition("the queue has consumers"));
                    }
                    if bits & 2 != 0 && count > 0 {
                        return Err(Fail::precondition("the queue is not empty"));
                    }
                    self.amqp.delete_queue(&name)?;
                }
                if bits & 4 == 0 {
                    self.method(number, Writer::method(50, 41).long(count as u32));
                }
            }
            (60, 10) => {
                let size = m.long()?;
                let count = m.short()?;
                if size != 0 {
                    return Err(Fail::not_implemented("prefetch by size"));
                }
                channel.prefetch = usize::from(count);
                self.method(number, Writer::method(60, 11));
            }
            (60, 20) => {
                m.short()?;
                let name = name_or_last(m.short_string()?, channel);
                let mut tag = m.short_string()?;
                let bits = m.octet()?;
                self.check(&name)?;
                if tag.is_empty() {
                    tag = format!("amq.ctag-{}", self.new_name());
                }
                if channel.consumers.contains_key(&tag) {
                    return Err(Fail::connection(530, "NOT_ALLOWED - consumer tag in use"));
                }
                if bits & 4 != 0 && self.consumers_of(&name) > 0 {
                    return Err(Fail::refused("the queue has consumers"));
                }
                *self.amqp.consumers.lock().unwrap().entry(name.clone()).or_insert(0) += 1;
                channel.consumers.insert(tag.clone(), Consumer { queue: name, no_ack: bits & 2 != 0, unacked: 0 });
                if bits & 8 == 0 {
                    self.method(number, Writer::method(60, 21).short_string(&tag));
                }
            }
            (60, 30) => {
                let tag = m.short_string()?;
                let no_wait = m.octet()? & 1 != 0;
                self.cancel(channel, &tag)?;
                if !no_wait {
                    self.method(number, Writer::method(60, 31).short_string(&tag));
                }
            }
            (60, 40) => {
                m.short()?;
                let exchange = m.short_string()?;
                let routing_key = m.short_string()?;
                let bits = m.octet()?;
                if bits & 2 != 0 {
                    return Err(Fail::not_implemented("immediate"));
                }
                if !exchange.is_empty() && self.kind_of(&exchange).is_none() {
                    return Err(Fail::not_found(format!("no exchange '{exchange}'")));
                }
                channel.publishing = Some(Publishing { exchange, routing_key, mandatory: bits & 1 != 0, properties: None, size: 0, body: Vec::new() });
            }
            (60, 70) => {
                m.short()?;
                let name = name_or_last(m.short_string()?, channel);
                let no_ack = m.octet()? & 1 != 0;
                self.check(&name)?;
                let Some(lease) = self.lease(&name, 1)?.and_then(|l| l.into_iter().next()) else {
                    self.method(number, Writer::method(60, 72).short_string(""));
                    return Ok(());
                };
                let content = lease.content;
                channel.delivery_tag += 1;
                let reply = Writer::method(60, 71)
                    .long_long(channel.delivery_tag)
                    .octet(u8::from(lease.attempt > 1))
                    .short_string(&content.exchange)
                    .short_string(&content.routing_key)
                    .long(self.amqp.ready(&name) as u32);
                self.method(number, reply);
                self.content(number, &content);
                let unacked = Unacked { queue: name, token: lease.token, consumer: None };
                if no_ack {
                    self.settle_one(&unacked, Settle::Ack)?;
                } else {
                    channel.unacked.insert(channel.delivery_tag, unacked);
                }
            }
            (60, 80) => {
                let tag = m.long_long()?;
                let multiple = m.octet()? & 1 != 0;
                self.settle(channel, tag, multiple, Settle::Ack)?;
            }
            (60, 90) => {
                let tag = m.long_long()?;
                let how = if m.octet()? & 1 != 0 { Settle::Requeue } else { Settle::Reject };
                self.settle(channel, tag, false, how)?;
            }
            (60, 120) => {
                let tag = m.long_long()?;
                let bits = m.octet()?;
                let how = if bits & 2 != 0 { Settle::Requeue } else { Settle::Reject };
                self.settle(channel, tag, bits & 1 != 0, how)?;
            }
            (60, 100 | 110) => {
                if m.octet()? & 1 == 0 {
                    return Err(Fail::not_implemented("recover without requeue"));
                }
                self.settle(channel, 0, true, Settle::Requeue)?;
                if method == 110 {
                    self.method(number, Writer::method(60, 111));
                }
            }
            (85, 10) => {
                channel.confirm = true;
                if m.octet()? & 1 == 0 {
                    self.method(number, Writer::method(85, 11));
                }
            }
            _ => return Err(Fail::not_implemented(format!("method {class}.{method}"))),
        }
        Ok(())
    }

    fn binding(&mut self, exchange: &str, destination: &str, key: &str, arguments: &Table, bind: bool) -> Outcome<()> {
        if exchange.is_empty() {
            return Err(Fail::refused("the default exchange has no bindings of its own"));
        }
        let kind = self.kind_of(exchange).ok_or_else(|| Fail::not_found(format!("no exchange '{exchange}'")))?;
        let pattern = if kind == "headers" {
            let mode = arguments.get("x-match").and_then(Value::text).unwrap_or_else(|| "all".to_string());
            let mut pairs = Vec::new();
            for (name, value) in arguments.iter().filter(|(n, _)| !n.starts_with("x-")) {
                pairs.push(header(name, value).ok_or_else(|| Fail::precondition("header values with spaces, ',' or '=' are not supported"))?);
            }
            pairs.sort();
            if !(mode == "all" || mode == "any") || pairs.is_empty() {
                return Err(Fail::precondition("x-match is all or any, with at least one header"));
            }
            format!("{mode},{}", pairs.join(","))
        } else {
            key.to_string()
        };
        // Bindings are kept one per line, fields separated by spaces.
        if pattern.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(Fail::precondition("binding keys without spaces only"));
        }
        if let Some(other) = destination.strip_prefix("x:") {
            if self.kind_of(other).is_none() {
                return Err(Fail::not_found(format!("no exchange '{other}'")));
            }
        }
        let operation = if bind { "xbind" } else { "xunbind" };
        let reply = self.amqp.op(format!("{operation} {exchange} {destination} {}", b64_encode(pattern.as_bytes())))?;
        match reply.strip_prefix("ERR ") {
            Some(why) => Err(Fail::precondition(why.to_string())),
            None => Ok(()),
        }
    }

    fn declare_exchange(&mut self, number: u16, m: &mut Reader) -> Outcome<()> {
        m.short()?;
        let name = m.short_string()?;
        let kind = m.short_string()?;
        let bits = m.octet()?;
        m.table()?;
        let existing = if name.is_empty() { Some("direct".to_string()) } else { self.kind_of(&name) };
        if bits & 1 != 0 {
            // passive
            if existing.is_none() {
                return Err(Fail::not_found(format!("no exchange '{name}'")));
            }
        } else {
            let wanted = match kind.as_str() {
                "direct" => "direct",
                "fanout" => "fanout",
                "topic" => "words",
                "headers" => "headers",
                _ => return Err(Fail::connection(503, format!("COMMAND_INVALID - unknown exchange type '{kind}'"))),
            };
            if name.is_empty() {
                return Err(Fail::refused("the default exchange is built in"));
            }
            match existing {
                Some(other) if other != wanted => return Err(Fail::precondition(format!("exchange '{name}' has another type"))),
                Some(_) => {}
                None => {
                    if name.starts_with("amq.") {
                        return Err(Fail::refused("names starting with 'amq.' are reserved"));
                    }
                    if !crate::exchanges::is_exchange_name(&name) {
                        return Err(Fail::precondition("exchange names are 1-127 letters, digits, '-', '_' or '.'"));
                    }
                    self.amqp.op(format!("xdeclare {name} {wanted}"))?;
                }
            }
        }
        if bits & 16 == 0 {
            self.method(number, Writer::method(40, 11));
        }
        Ok(())
    }

    fn declare_queue(&mut self, number: u16, channel: &mut Channel, m: &mut Reader) -> Outcome<()> {
        m.short()?;
        let mut name = m.short_string()?;
        let bits = m.octet()?;
        let arguments = m.table()?;
        let (passive, exclusive, auto_delete, no_wait) = (bits & 1 != 0, bits & 4 != 0, bits & 8 != 0, bits & 16 != 0);
        if name.is_empty() {
            name = if passive { channel.last_queue.clone() } else { format!("amq.gen-{}", self.new_name()) };
        }
        if !passive {
            let (ttl, max_length, deliveries, mut settings) = declaration(&arguments)?;
            let exists = self.amqp.state.queues.lock().unwrap().contains_key(&name);
            if !exists {
                if !crate::is_valid_queue_name(&name) {
                    return Err(Fail::precondition("queue names are 1-64 letters, digits, '-', '_' or '.'"));
                }
                settings.temporary = exclusive || auto_delete;
                self.create_queue(&name, ttl, max_length, deliveries, &settings)?;
                if exclusive {
                    self.amqp.owners.lock().unwrap().insert(name.clone(), self.id);
                }
                if auto_delete {
                    self.auto_delete.insert(name.clone());
                }
            } else {
                let differs = match self.amqp.settings(&name) {
                    Some(existing) => existing.arguments != settings.arguments,
                    None => !arguments.is_empty(),
                };
                if differs {
                    return Err(Fail::precondition(format!("queue '{name}' exists with other arguments")));
                }
            }
        }
        self.check(&name)?;
        channel.last_queue = name.clone();
        if !no_wait {
            let reply = Writer::method(50, 11).short_string(&name).long(self.amqp.ready(&name) as u32).long(self.consumers_of(&name) as u32);
            self.method(number, reply);
        }
        Ok(())
    }

    fn create_queue(&self, name: &str, ttl: Option<u64>, max_length: Option<usize>, max_deliveries: u32, settings: &Settings) -> Outcome<()> {
        let field = |v: Option<u64>| v.map_or_else(|| "-".to_string(), |v| v.to_string());
        let operation =
            format!("create {name} {} {} {max_deliveries} {}", field(ttl), field(max_length.map(|n| n as u64)), b64_encode(settings.text().as_bytes()));
        match self.amqp.op(operation)?.as_str() {
            "CASE" => Err(Fail::precondition("a queue with the same name in different case exists")),
            "BAD" => Err(Fail::precondition("invalid queue options")),
            _ => Ok(()),
        }
    }
}

/// The queue options of the `x-` arguments: TTL, maximum length, deliveries, and what AMQP keeps itself.
/// What cannot be honoured is refused.
fn declaration(arguments: &Table) -> Outcome<(Option<u64>, Option<usize>, u32, Settings)> {
    let number = |key: &str| match arguments.get(key) {
        None => Ok(None),
        Some(Value::Number(n)) if *n >= 0 => Ok(Some(*n as u64)),
        _ => Err(Fail::precondition(format!("{key} takes a number of 0 or more"))),
    };
    let text = |key: &str| match arguments.get(key) {
        None => Ok(None),
        Some(Value::Text(s)) => Ok(Some(s.clone())),
        _ => Err(Fail::precondition(format!("{key} takes a string"))),
    };
    for key in ["x-expires", "x-single-active-consumer", "x-max-length-bytes"] {
        if arguments.contains_key(key) {
            return Err(Fail::precondition(format!("{key} is not supported")));
        }
    }
    let overflow = text("x-overflow")?.unwrap_or_else(|| "drop-head".to_string());
    if overflow != "drop-head" && overflow != "reject-publish" {
        return Err(Fail::precondition("x-overflow is drop-head or reject-publish"));
    }
    let (ttl, max_length, limit) = (number("x-message-ttl")?, number("x-max-length")?, number("x-delivery-limit")?);
    if ttl.is_some_and(|t| t > NO_EXPIRY_MS) || max_length.is_some_and(|n| n > i32::MAX as u64) {
        return Err(Fail::precondition("argument too large"));
    }
    if max_length == Some(0) {
        return Err(Fail::precondition("x-max-length is at least 1"));
    }
    let reject = overflow == "reject-publish";
    let max_length = max_length.map(|n| n as usize);
    // Like a classic queue: given back as often as the consumer likes, unless a delivery limit is set.
    let deliveries = limit.map_or(u32::MAX, |n| u32::try_from(n + 1).unwrap_or(u32::MAX));
    let settings = Settings {
        arguments: ["x-message-ttl", "x-max-length", "x-delivery-limit", "x-overflow", "x-dead-letter-exchange", "x-dead-letter-routing-key"]
            .iter()
            .filter_map(|&k| arguments.get(k).map(|v| format!("{k}={}", v.text().unwrap_or_default())))
            .collect::<Vec<_>>()
            .join(";"),
        dead_exchange: text("x-dead-letter-exchange")?,
        dead_key: text("x-dead-letter-routing-key")?,
        reject_above: max_length.filter(|_| reject),
        temporary: false,
    };
    Ok((ttl, max_length.filter(|_| !reject), deliveries, settings))
}
