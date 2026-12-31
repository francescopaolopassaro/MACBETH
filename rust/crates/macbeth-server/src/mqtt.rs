//! MQTT 3.1.1 and 5 broker for the Rust server. Every publish is also appended to the durable log.
//! MQTT 5: reason codes, message properties, session and message expiry, will delay, subscription options, topic
//! aliases both ways, receive maximum and maximum packet size, shared subscriptions, subscription identifiers and
//! SCRAM-SHA-256. Not: server redirection.
//! Authentication: when a users file is configured, CONNECT must carry a username and a password that match a
//! `pbkdf2-sha256` hash or a `scram-sha-256` verifier in it (the same formats as the .NET `PasswordHasher`). Without a users file, anonymous
//! clients are accepted, as before.

use macbeth_core::password::ScramExchange;
use crate::admin::Kept;
use crate::mqtt_props as props;
use crate::mqtt_tls::{Link, LinkReader};
use crate::State;
use rustls::ServerConfig;
use macbeth_core::acl::{Acl, Action};
use macbeth_core::{is_valid_filter, is_valid_topic_name, matches, Envelope};
use std::collections::HashMap;
use std::io::{self, BufReader, Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize};
use std::sync::mpsc::{sync_channel, SyncSender, TrySendError};
use crate::Slot;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const CONNECT: u8 = 1;
const PUBLISH: u8 = 3;
const PUBACK: u8 = 4;
const PUBREC: u8 = 5;
const PUBREL: u8 = 6;
const PUBCOMP: u8 = 7;
const SUBSCRIBE: u8 = 8;
const UNSUBSCRIBE: u8 = 10;
const PINGREQ: u8 = 12;
const DISCONNECT: u8 = 14;
const AUTH: u8 = 15;
const SCRAM: &str = "SCRAM-SHA-256";

const MAX_PACKET: usize = 1024 * 1024;
/// QoS 2 publishes of one client waiting for PUBREL (announced to MQTT 5 clients as their receive maximum).
const MAX_INBOUND_QOS2: usize = 100;
/// Topic aliases an MQTT 5 client may use.
const TOPIC_ALIAS_MAXIMUM: u16 = 16;

/// Encodes the MQTT "remaining length" variable-length integer.
pub fn encode_remaining(mut len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            return out;
        }
    }
}

fn read_remaining(r: &mut impl Read) -> io::Result<usize> {
    let mut value = 0usize;
    let mut multiplier = 1usize;
    for _ in 0..4 {
        let mut b = [0u8; 1];
        r.read_exact(&mut b)?;
        value += (b[0] & 0x7F) as usize * multiplier;
        if b[0] & 0x80 == 0 {
            return Ok(value);
        }
        multiplier *= 128;
    }
    Err(invalid("remaining length has more than four bytes"))
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

/// An error with the reason code an MQTT 5 client is told before the connection closes.
#[derive(Debug)]
struct Refusal(u8, &'static str);

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.1)
    }
}

impl std::error::Error for Refusal {}

fn refusal(reason: u8, message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, Refusal(reason, message))
}

/// The reason code for a failed read or packet: what the error says, keep alive timeout, or protocol error.
fn reason_of(error: &io::Error) -> u8 {
    match error.kind() {
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => 0x8D,
        _ => error.get_ref().and_then(|e| e.downcast_ref::<Refusal>()).map_or(0x82, |r| r.0),
    }
}

/// One complete control packet: type (high nibble of the first byte), flags (low nibble) and body.
pub struct Packet {
    pub kind: u8,
    pub flags: u8,
    pub body: Vec<u8>,
}

pub fn read_packet(r: &mut impl Read) -> io::Result<Packet> {
    let mut first = [0u8; 1];
    r.read_exact(&mut first)?;
    let len = read_remaining(r)?;
    if len > MAX_PACKET {
        return Err(refusal(0x95, "packet too large"));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body)?;
    Ok(Packet { kind: first[0] >> 4, flags: first[0] & 0x0F, body })
}

fn packet(first: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    out.extend(encode_remaining(body.len()));
    out.extend_from_slice(body);
    out
}

fn put_string(out: &mut Vec<u8>, s: &str) {
    out.extend((s.len() as u16).to_be_bytes());
    out.extend(s.as_bytes());
}

/// Cursor over a packet body.
struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if self.data.len() - self.pos < n {
            return Err(invalid("truncated packet"));
        }
        let slice = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(slice)
    }

    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> io::Result<u16> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn lp_bytes(&mut self) -> io::Result<&'a [u8]> {
        let n = self.u16()? as usize;
        self.take(n)
    }

    fn string(&mut self) -> io::Result<String> {
        let bytes = self.lp_bytes()?;
        String::from_utf8(bytes.to_vec()).map_err(|_| invalid("string is not UTF-8"))
    }

    /// An MQTT 5 property list: its length as a variable integer, then the properties.
    fn properties(&mut self) -> io::Result<&'a [u8]> {
        let mut length = 0usize;
        for shift in [0, 7, 14, 21] {
            let byte = self.u8()?;
            length |= usize::from(byte & 0x7F) << shift;
            if byte & 0x80 == 0 {
                return self.take(length);
            }
        }
        Err(invalid("malformed property length"))
    }

    fn rest(&mut self) -> &'a [u8] {
        let slice = &self.data[self.pos..];
        self.pos = self.data.len();
        slice
    }

    fn at_end(&self) -> bool {
        self.pos >= self.data.len()
    }
}

/// Last will: published by the broker if the connection ends without a DISCONNECT.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Will {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub retain: bool,
}

pub struct Connect {
    pub client_id: String,
    pub keep_alive: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub will: Option<Will>,
    pub clean_session: bool,
    /// Protocol level: 4 (3.1.1) or 5.
    pub level: u8,
    /// MQTT 5: the properties of CONNECT and of the will, as on the wire.
    pub properties: Vec<u8>,
    pub will_properties: Vec<u8>,
}

pub fn parse_connect(body: &[u8]) -> io::Result<Connect> {
    let mut c = Cursor::new(body);
    if c.string()? != "MQTT" {
        return Err(invalid("protocol name must be MQTT"));
    }
    let level = c.u8()?;
    if level != 4 && level != 5 {
        return Err(invalid("only MQTT 3.1.1 (level 4) and 5 are supported"));
    }
    let flags = c.u8()?;
    if flags & 0x01 != 0 {
        return Err(invalid("reserved connect flag set"));
    }
    let keep_alive = c.u16()?;
    let properties = if level == 5 { c.properties()?.to_vec() } else { Vec::new() };
    let client_id = c.string()?;
    let mut will_properties = Vec::new();
    let will = if flags & 0x04 != 0 {
        if level == 5 {
            will_properties = c.properties()?.to_vec();
        }
        let topic = c.string()?;
        let payload = c.lp_bytes()?.to_vec();
        let qos = (flags >> 3) & 0x03;
        if !is_valid_topic_name(&topic) {
            return Err(invalid("invalid will topic"));
        }
        if qos == 3 {
            return Err(invalid("will QoS 3 is not valid"));
        }
        Some(Will { topic, payload, qos, retain: flags & 0x20 != 0 })
    } else {
        None
    };
    let username = if flags & 0x80 != 0 { Some(c.string()?) } else { None };
    let password = if flags & 0x40 != 0 {
        Some(String::from_utf8(c.lp_bytes()?.to_vec()).map_err(|_| invalid("password is not UTF-8"))?)
    } else {
        None
    };
    Ok(Connect { client_id, keep_alive, username, password, will, clean_session: flags & 0x02 != 0, level, properties, will_properties })
}

/// Where a connection's bytes go: the plain socket, or the TLS link that encrypts them.
pub enum Out {
    Plain(Mutex<TcpStream>),
    Tls(Arc<Link>),
}

impl Out {
    fn write(&self, bytes: &[u8]) -> io::Result<()> {
        match self {
            Out::Plain(socket) => socket.lock().unwrap().write_all(bytes),
            Out::Tls(link) => link.write_plain(bytes),
        }
    }
}

/// Packets waiting to be written to one client. A client that falls this far behind is disconnected.
const OUTBOUND_CAPACITY: usize = 2048;
/// Time allowed to send CONNECT after the TCP (and TLS) connection opens.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Time allowed for one socket write before the client is considered gone.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_SUBSCRIPTIONS_PER_CONNECTION: usize = 1000;

/// A connected client. Packets are queued and written by the connection's writer thread, so a slow client
/// never blocks the publisher that fans out to it.
pub struct Conn {
    pub id: String,
    /// Authenticated user name, empty for anonymous clients. ACL rules are checked against it.
    pub user: String,
    /// An empty entry tells the writer to close the connection once the rest is written.
    outbound: SyncSender<Vec<u8>>,
    packet_ids: AtomicU64,
    /// Last will still pending. Cleared by DISCONNECT.
    will: Mutex<Option<Will>>,
    will_properties: Vec<u8>,
    /// QoS 2 packet ids received but not yet released by PUBREL: a repeat with the same id is not delivered again.
    inbound_qos2: Mutex<std::collections::HashSet<u16>>,
    /// Protocol level: 4 or 5.
    level: u8,
    /// True when a session is kept for this connection. Set when it is opened.
    persistent: AtomicBool,
    /// MQTT 5 session expiry interval, in seconds.
    expiry: AtomicU32,
    /// The limits of an MQTT 5 client: messages above QoS 0 not yet acknowledged, and bytes of one packet.
    receive_maximum: usize,
    max_packet: usize,
    flight: Mutex<Flight>,
    /// MQTT 5 topic aliases the client has set.
    aliases: Mutex<HashMap<u16, String>>,
    /// Set when the connection authenticated with SCRAM; then the exchange of a re-authentication under way.
    scram: bool,
    reauthentication: Mutex<Option<ScramExchange>>,
    /// Used to close this connection when another one takes over its client id.
    socket: TcpStream,
}

/// Flow control towards a client that limits what it takes: ids sent, and messages waiting for room.
#[derive(Default)]
struct Flight {
    sent: std::collections::HashSet<u16>,
    waiting: std::collections::VecDeque<(u16, Vec<u8>)>,
}

impl Conn {
    fn v5(&self) -> bool {
        self.level == 5
    }

    fn persistent(&self) -> bool {
        self.persistent.load(Ordering::Relaxed)
    }

    /// Queues a delivery from another thread without waiting. A full queue means a slow consumer: it is disconnected.
    fn offer(&self, bytes: Vec<u8>) {
        if let Err(TrySendError::Full(_)) = self.outbound.try_send(bytes) {
            let _ = self.socket.shutdown(std::net::Shutdown::Both);
        }
    }

    /// Sends a message above QoS 0, holding it back while the client has as many as it accepts.
    fn offer_publish(&self, id: u16, bytes: Vec<u8>) {
        self.publish_in_flight(id, bytes, false);
    }

    /// As `offer_publish`; `wait` (only on this connection's own thread) waits for room instead of giving up.
    fn publish_in_flight(&self, id: u16, bytes: Vec<u8>, wait: bool) {
        let go = |bytes: Vec<u8>| {
            if wait {
                let _ = self.outbound.send(bytes);
            } else {
                self.offer(bytes);
            }
        };
        if self.receive_maximum >= usize::from(u16::MAX) {
            return go(bytes);
        }
        let mut flight = self.flight.lock().unwrap();
        if flight.sent.len() < self.receive_maximum {
            flight.sent.insert(id);
            drop(flight);
            go(bytes);
        } else {
            if flight.waiting.len() >= MAX_PENDING_PER_SESSION {
                flight.waiting.pop_front();
            }
            flight.waiting.push_back((id, bytes));
        }
    }

    /// The client is done with this id: the next message waiting goes out.
    fn completed(&self, id: u16) {
        let mut flight = self.flight.lock().unwrap();
        if flight.sent.remove(&id) {
            if let Some((next, bytes)) = flight.waiting.pop_front() {
                flight.sent.insert(next);
                self.offer(bytes);
            }
        }
    }

    /// Queues a reply from this connection's own thread: waits for room (bounded by the write timeout).
    fn send(&self, bytes: &[u8]) -> io::Result<()> {
        self.outbound.send(bytes.to_vec()).map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "connection is closed"))
    }

    /// Closes the connection, telling an MQTT 5 client why.
    fn end(&self, reason: u8) {
        let told = self.v5() && self.outbound.try_send(packet(DISCONNECT << 4, &[reason])).is_ok() && self.outbound.try_send(Vec::new()).is_ok();
        if !told {
            let _ = self.socket.shutdown(std::net::Shutdown::Both);
        } else if let Ok(socket) = self.socket.try_clone() {
            // For a client that does not read.
            thread::spawn(move || {
                thread::sleep(Duration::from_secs(2));
                let _ = socket.shutdown(std::net::Shutdown::Both);
            });
        }
    }

    fn next_packet_id(&self) -> u16 {
        ((self.packet_ids.fetch_add(1, Ordering::Relaxed) % 65_535) + 1) as u16
    }

    /// The PUBLISH of a message for this client; None when it expired or is larger than the client takes.
    fn publish_packet(&self, message: &Queued, qos: u8, id: u16, duplicate: bool) -> Option<Vec<u8>> {
        let properties = props::for_delivery(&message.properties, message.at_ms, crate::now_ms())?;
        let mut body = Vec::new();
        put_string(&mut body, &message.topic);
        if qos > 0 {
            body.extend(id.to_be_bytes());
        }
        if self.v5() {
            body.extend(encode_remaining(properties.len()));
            body.extend(properties);
        }
        body.extend_from_slice(&message.payload);
        let first = (PUBLISH << 4) | (qos << 1) | u8::from(message.retain) | if duplicate { 0x08 } else { 0 };
        let bytes = packet(first, &body);
        (bytes.len() <= self.max_packet).then_some(bytes)
    }
}

struct Subscription {
    conn: Arc<Conn>,
    filter: String,
    qos: u8,
    /// MQTT 5 subscription options (no local, retain as published, retain handling); 0 for 3.1.1.
    options: u8,
    /// MQTT 5 subscription identifier; 0 for none.
    identifier: u32,
}

const NO_LOCAL: u8 = 0x04;
/// Prefix of a shared subscription: `$share/group/filter`.
const SHARE_PREFIX: &str = "$share/";

/// The filter inside a shared subscription; None when the group or the filter is missing.
fn shared_filter(subscription: &str) -> Option<&str> {
    let (group, filter) = subscription.strip_prefix(SHARE_PREFIX)?.split_once('/')?;
    (!group.is_empty() && !group.contains(['+', '#']) && !filter.is_empty()).then_some(filter)
}

/// The topic aliases the server gives to a client, applied as the packets are written: the first topics sent take
/// them, and later packets of the same topic carry the alias alone.
fn alias_publish(bytes: Vec<u8>, aliases: &mut HashMap<Vec<u8>, u16>, maximum: u16, max_packet: usize) -> Vec<u8> {
    if maximum == 0 || bytes.first().is_none_or(|first| first >> 4 != PUBLISH) {
        return bytes;
    }
    let rewritten = (|| -> Option<(Vec<u8>, Vec<u8>, u16, bool)> {
        let mut c = Cursor::new(&bytes[1..]);
        while c.u8().ok()? & 0x80 != 0 {}
        let topic = c.lp_bytes().ok()?.to_vec();
        let id = if (bytes[0] >> 1) & 0x03 > 0 { Some(c.u16().ok()?) } else { None };
        let properties = c.properties().ok()?;
        let (alias, known) = match aliases.get(&topic) {
            Some(alias) => (*alias, true),
            None if aliases.len() < usize::from(maximum) => (aliases.len() as u16 + 1, false),
            None => return None,
        };
        let mut body = Vec::new();
        let name: &[u8] = if known { &[] } else { &topic };
        body.extend((name.len() as u16).to_be_bytes());
        body.extend_from_slice(name);
        if let Some(id) = id {
            body.extend(id.to_be_bytes());
        }
        let mut with_alias = properties.to_vec();
        props::put(&mut with_alias, props::TOPIC_ALIAS, &alias.to_be_bytes());
        body.extend(encode_remaining(with_alias.len()));
        body.extend(with_alias);
        body.extend_from_slice(c.rest());
        Some((packet(bytes[0], &body), topic, alias, known))
    })();
    match rewritten {
        // Adding the alias must not make the packet larger than the client takes.
        Some((packet, topic, alias, known)) if packet.len() <= max_packet => {
            if !known {
                aliases.insert(topic, alias);
            }
            packet
        }
        _ => bytes,
    }
}
const AS_PUBLISHED: u8 = 0x08;

/// A will waiting for its delay.
struct PendingWill {
    will: Will,
    properties: Vec<u8>,
}

pub struct Broker {
    state: Arc<State>,
    subs: Mutex<Vec<Subscription>>,
    anonymous: AtomicU64,
    /// Username to `pbkdf2-sha256` hash. None means anonymous clients are accepted.
    users: Option<HashMap<String, String>>,
    /// TLS configuration. None means plain TCP.
    tls: Option<Arc<ServerConfig>>,
    /// Topic access control. With no rules and the default allow, behaviour is unchanged.
    /// Retained messages: last payload per topic. An empty payload clears the topic.
    /// Persistent sessions by client id. Written to the sessions file on every change, so they survive a restart.
    sessions: Mutex<HashMap<String, Session>>,
    /// Lines appended to the sessions file since it was last rewritten whole.
    appended: AtomicU64,
    /// The current connection of each client id. Locked before `subs` and `sessions`.
    live: Mutex<HashMap<String, Arc<Conn>>>,
    /// MQTT 5 wills waiting for their delay, by client id.
    wills: Mutex<HashMap<String, (u64, PendingWill)>>,
    will_numbers: AtomicU64,
    /// What unknown SCRAM users are challenged with.
    scram_secret: [u8; 32],
    /// Whose turn it is in each shared subscription.
    turns: Mutex<HashMap<String, u64>>,
}

/// A message for a client: as published, with the QoS and the retain flag it is delivered with.
#[derive(Clone)]
struct Queued {
    topic: String,
    payload: Vec<u8>,
    qos: u8,
    retain: bool,
    /// What travels with an MQTT 5 message, and when it was published (for its expiry).
    properties: Vec<u8>,
    at_ms: u64,
}

impl Queued {
    /// The end of its line in the sessions file.
    fn more(&self) -> String {
        if !self.retain && self.properties.is_empty() {
            return String::new();
        }
        format!(" {} {} {}", u8::from(self.retain), crate::b64_encode(&self.properties), self.at_ms)
    }
}

/// What is kept per client id (clean_session = 0, or an MQTT 5 session expiry above 0): subscriptions across
/// connections, and messages (QoS 1 and 2) waiting for the client while it is offline. The queue is bounded: the
/// oldest message is dropped first.
#[derive(Default)]
struct Session {
    /// User that created the session: another user with the same client id starts a new one.
    user: String,
    /// Filter, granted QoS, subscription options, subscription identifier.
    subs: Vec<(String, u8, u8, u32)>,
    pending: std::collections::VecDeque<Queued>,
    online: bool,
    /// When the client went away, in Unix milliseconds; 0 while it is connected.
    offline_since: u64,
    /// MQTT 5 session expiry interval in seconds; None for a 3.1.1 session.
    expiry: Option<u32>,
    /// Sent with QoS 1 or 2 and not acknowledged yet: sent again at the next connection (MQTT 3.1.1, 4.4).
    inflight: Vec<InFlight>,
}

#[derive(Clone)]
struct InFlight {
    id: u16,
    /// PUBREC received: only PUBREL is left to do.
    released: bool,
    /// Held back by the receive maximum when the connection ended: the next send is the first one.
    unsent: bool,
    message: Queued,
}

impl InFlight {
    fn packet(&self, conn: &Conn, duplicate: bool) -> Option<Vec<u8>> {
        if self.released {
            return Some(packet((PUBREL << 4) | 0x02, &self.id.to_be_bytes()));
        }
        conn.publish_packet(&self.message, self.message.qos, self.id, duplicate && !self.unsent)
    }

    fn line(&self, client: &str) -> String {
        format!(
            "F {} {} {} {} {}{}\n{}",
            crate::b64_encode(client.as_bytes()),
            self.id,
            self.message.qos,
            crate::b64_encode(self.message.topic.as_bytes()),
            crate::b64_encode(&self.message.payload),
            self.message.more(),
            if self.released { format!("R {} {}\n", crate::b64_encode(client.as_bytes()), self.id) } else { String::new() }
        )
    }
}

impl Session {
    /// How long the session is kept after its client left, in milliseconds; None for ever.
    fn expiry_ms(&self, cap_ms: u64) -> Option<u64> {
        let own = self.expiry.filter(|s| *s != u32::MAX).map(|s| u64::from(s) * 1000);
        let cap = (cap_ms > 0).then_some(cap_ms);
        own.into_iter().chain(cap).min()
    }

    /// Records a message about to be sent, with a packet id not used by another one in flight.
    fn track(&mut self, conn: &Conn, message: Queued) -> InFlight {
        let mut id = conn.next_packet_id();
        while self.inflight.iter().any(|f| f.id == id) {
            id = conn.next_packet_id();
        }
        if self.inflight.len() >= MAX_PENDING_PER_SESSION {
            self.inflight.remove(0);
        }
        let message = InFlight { id, released: false, unsent: false, message };
        self.inflight.push(message.clone());
        message
    }
}

const MAX_PENDING_PER_SESSION: usize = 1000;

/// A member of a shared subscription; without a connection when it is away.
struct Member {
    client: String,
    conn: Option<Arc<Conn>>,
    qos: u8,
    options: u8,
    identifier: u32,
}

/// Sends one message to one connection that keeps no session.
fn deliver(conn: &Conn, message: &Queued) {
    let id = if message.qos == 0 { 0 } else { conn.next_packet_id() };
    // A client that has gone away must not stop the others.
    if let Some(bytes) = conn.publish_packet(message, message.qos, id, false) {
        if message.qos == 0 {
            conn.offer(bytes);
        } else {
            conn.offer_publish(id, bytes);
        }
    }
}

/// Loads a users file: one `name:hash` per line; blank lines and lines starting with `#` are ignored.
pub fn load_users(text: &str) -> io::Result<HashMap<String, String>> {
    let mut users = HashMap::new();
    for (n, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((name, hash)) = line.split_once(':') else {
            return Err(invalid(&format!("users file line {}: expected name:hash", n + 1)));
        };
        if name.is_empty() || !macbeth_core::password::is_hash(hash) {
            return Err(invalid(&format!("users file line {}: hash must be pbkdf2-sha256 or scram-sha-256", n + 1)));
        }
        users.insert(name.to_string(), hash.to_string());
    }
    Ok(users)
}

impl Broker {
    pub fn new(state: Arc<State>, users: Option<HashMap<String, String>>, tls: Option<Arc<ServerConfig>>, acl: Acl) -> Self {
        state.set_acl_base(acl);
        Self {
            subs: Mutex::new(Vec::new()),
            anonymous: AtomicU64::new(1),
            users,
            tls,
            sessions: Mutex::new(load_sessions(&state.sessions_file)),
            live: Mutex::new(HashMap::new()),
            wills: Mutex::default(),
            will_numbers: AtomicU64::new(0),
            turns: Mutex::default(),
            scram_secret: random(),
            appended: AtomicU64::new(0),
            state,
        }
    }

    /// The last will of a connection that ended without DISCONNECT (or, in MQTT 5, with one that asks for it). The
    /// will is taken once. MQTT 5 can delay it, and a client back in time cancels it.
    fn publish_will(self: &Arc<Self>, conn: &Arc<Conn>) {
        let Some(will) = conn.will.lock().unwrap().take() else { return };
        if !self.state.acl.read().unwrap().is_allowed(&conn.user, Action::Publish, &will.topic) {
            return;
        }
        let list = props::read(&conn.will_properties).unwrap_or_default();
        let delay = props::number(&list, props::WILL_DELAY).unwrap_or(0).min(conn.expiry.load(Ordering::Relaxed));
        let pending = PendingWill { properties: props::travelling(&list, will.retain, self.origin(conn), will.qos), will };
        if delay == 0 {
            return self.send_will(pending);
        }
        if self.live.lock().unwrap().get(&conn.id).is_some_and(|c| !Arc::ptr_eq(c, conn)) {
            return; // the client is back already
        }
        let number = self.will_numbers.fetch_add(1, Ordering::Relaxed);
        self.wills.lock().unwrap().insert(conn.id.clone(), (number, pending));
        let (weak, client) = (Arc::downgrade(self), conn.id.clone());
        thread::spawn(move || {
            thread::sleep(Duration::from_secs(u64::from(delay)));
            let Some(broker) = weak.upgrade() else { return };
            let due = {
                let mut wills = broker.wills.lock().unwrap();
                wills.get(&client).is_some_and(|w| w.0 == number).then(|| wills.remove(&client)).flatten()
            };
            if let Some((_, pending)) = due {
                broker.send_will(pending);
            }
        });
    }

    /// The client is back: with its session the will is dropped, with a new one it is published now.
    fn cancel_will(&self, client: &str, publish_now: bool) {
        let waiting = self.wills.lock().unwrap().remove(client);
        if let Some((_, pending)) = waiting.filter(|_| publish_now) {
            self.send_will(pending);
        }
    }

    fn send_will(&self, pending: PendingWill) {
        let PendingWill { will, properties } = pending;
        // A cluster follower cannot publish: the will is lost.
        if self.publish(&will.topic, &will.payload, will.qos, &properties).is_ok() && will.retain {
            let _ = self.state.set_retained_with(&will.topic, &will.payload, None, &properties);
        }
    }

    /// The client id of the publisher, when it has a subscription that must not receive its own messages.
    fn origin<'a>(&self, conn: &'a Arc<Conn>) -> Option<&'a str> {
        let mine = self.subs.lock().unwrap().iter().any(|s| Arc::ptr_eq(&s.conn, conn) && s.options & NO_LOCAL != 0);
        mine.then_some(conn.id.as_str())
    }

    /// True when the CONNECT credentials are accepted.
    fn authenticate(&self, connect: &Connect) -> bool {
        let Some(users) = &self.users else { return true };
        match (&connect.username, &connect.password, users.get(connect.username.as_deref().unwrap_or(""))) {
            (Some(_), Some(password), Some(stored)) => macbeth_core::password::verify(password, stored),
            _ => false,
        }
    }

    fn publish(&self, topic: &str, payload: &[u8], qos: u8, properties: &[u8]) -> io::Result<()> {
        let ts = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0);
        let mut envelope = Envelope::new(topic, payload.to_vec(), ts);
        envelope.properties = properties.to_vec(); // kept in the log too
        // In a cluster the leader replicates it, and every node delivers it when it is committed. A follower
        // refuses, which closes the connection: MQTT 3.1.1 has no way to redirect.
        if let Some(cluster) = self.state.cluster.get() {
            return cluster.publish_with(&envelope, qos, properties).map(|_| ()).map_err(|e| io::Error::other(e.reply()));
        }
        // Durable first: a publish is acknowledged only once it is in the log.
        self.state.append(&envelope)?;
        self.state.feed(&envelope)?;
        self.fan_out(topic, payload, qos, properties)
    }

    /// Delivers a message that is already in the log.
    fn fan_out(&self, topic: &str, payload: &[u8], qos: u8, properties: &[u8]) -> io::Result<()> {
        let (retained, origin) = props::marks(properties);
        let at_ms = crate::now_ms();
        if props::for_delivery(properties, at_ms, at_ms).is_none() {
            return Ok(()); // an expiry of 0: nothing to deliver
        }
        let wanted = |client: &str, filter: &str, options: u8| matches(filter, topic) && !(options & NO_LOCAL != 0 && origin == Some(client));
        let message = |qos: u8, as_published: bool| Queued {
            topic: topic.to_string(),
            payload: payload.to_vec(),
            qos,
            retain: as_published && retained,
            properties: properties.to_vec(),
            at_ms,
        };

        // One delivery per client, at the highest QoS among its matching subscriptions; shared ones apart.
        let mut targets: HashMap<String, (Arc<Conn>, u8, bool, Vec<u32>)> = HashMap::new();
        // For each shared subscription that matches, the members connected now.
        let mut groups: HashMap<String, Vec<Member>> = HashMap::new();
        for s in self.subs.lock().unwrap().iter() {
            if s.filter.starts_with(SHARE_PREFIX) {
                if shared_filter(&s.filter).is_some_and(|inner| matches(inner, topic)) {
                    let member = Member { client: s.conn.id.clone(), conn: Some(Arc::clone(&s.conn)), qos: s.qos, options: s.options, identifier: s.identifier };
                    groups.entry(s.filter.clone()).or_default().push(member);
                }
            } else if wanted(&s.conn.id, &s.filter, s.options) {
                let target = targets.entry(s.conn.id.clone()).or_insert_with(|| (Arc::clone(&s.conn), 0, false, Vec::new()));
                target.1 = target.1.max(qos.min(s.qos));
                target.2 |= s.options & AS_PUBLISHED != 0;
                if s.identifier != 0 {
                    target.3.push(s.identifier);
                }
            }
        }
        // A group with nobody connected keeps the message for a member that is away.
        for (client, session) in self.sessions.lock().unwrap().iter().filter(|(_, s)| !s.online) {
            for (filter, member_qos, options, identifier) in &session.subs {
                if shared_filter(filter).is_some_and(|inner| matches(inner, topic)) {
                    let members = groups.entry(filter.clone()).or_default();
                    if members.iter().all(|m| m.conn.is_none()) {
                        members.push(Member { client: client.clone(), conn: None, qos: *member_qos, options: *options, identifier: *identifier });
                    }
                }
            }
        }

        for (conn, granted, as_published, identifiers) in targets.values() {
            let mut message = message(*granted, *as_published);
            props::put_identifiers(&mut message.properties, identifiers);
            self.send_to(conn, message, false)?;
        }

        let mut waiting: Vec<(String, Queued)> = Vec::new();
        for (filter, mut members) in groups {
            members.sort_by(|a, b| a.client.cmp(&b.client));
            let turn = {
                let mut turns = self.turns.lock().unwrap();
                let turn = turns.entry(filter).or_default();
                *turn += 1;
                *turn - 1
            };
            let member = &members[(turn % members.len() as u64) as usize];
            let mut message = message(qos.min(member.qos), member.options & AS_PUBLISHED != 0);
            if member.identifier != 0 {
                props::put_identifiers(&mut message.properties, &[member.identifier]);
            }
            match &member.conn {
                Some(conn) => self.send_to(conn, message, false)?,
                None if message.qos > 0 => waiting.push((member.client.clone(), message)),
                None => {}
            }
        }

        // Offline persistent sessions keep QoS 1 and 2 messages for their next connection.
        let mut sessions = self.sessions.lock().unwrap();
        let mut changed = false;
        for (client, session) in sessions.iter_mut().filter(|(client, s)| !s.online && !targets.contains_key(*client)) {
            let matching: Vec<(u8, u8, u32)> =
                session.subs.iter().filter(|(f, _, o, _)| !f.starts_with(SHARE_PREFIX) && wanted(client, f, *o)).map(|(_, q, o, i)| (qos.min(*q), *o, *i)).collect();
            let granted = matching.iter().map(|m| m.0).max().unwrap_or(0);
            if granted > 0 {
                let mut message = message(granted, matching.iter().any(|m| m.1 & AS_PUBLISHED != 0));
                let identifiers: Vec<u32> = matching.iter().map(|m| m.2).filter(|i| *i != 0).collect();
                props::put_identifiers(&mut message.properties, &identifiers);
                waiting.push((client.clone(), message));
            }
        }
        for (client, message) in waiting {
            if let Some(session) = sessions.get_mut(&client) {
                if session.pending.len() >= MAX_PENDING_PER_SESSION {
                    session.pending.pop_front();
                }
                session.pending.push_back(message);
                changed = true;
            }
        }
        if changed {
            self.save_sessions(&sessions)?;
        }
        Ok(())
    }

    /// Sends one message to a connected client, recording it first when its session is kept.
    fn send_to(&self, conn: &Arc<Conn>, message: Queued, wait: bool) -> io::Result<()> {
        let qos = message.qos;
        if qos > 0 && conn.persistent() {
            // Recorded before it is sent, so that it is sent again if no acknowledgement comes.
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(session) = sessions.get_mut(&conn.id) {
                if conn.publish_packet(&message, qos, 1, false).is_none() {
                    return Ok(()); // larger than the client takes
                }
                let tracked = session.track(conn, message);
                self.append_session_lines(&sessions, &tracked.line(&conn.id), true)?;
                drop(sessions);
                if let Some(bytes) = tracked.packet(conn, false) {
                    conn.publish_in_flight(tracked.id, bytes, wait);
                }
                return Ok(());
            }
        }
        if !wait {
            deliver(conn, &message);
            return Ok(());
        }
        let id = if qos == 0 { 0 } else { conn.next_packet_id() };
        if let Some(bytes) = conn.publish_packet(&message, qos, id, false) {
            if qos == 0 {
                conn.send(&bytes)?;
            } else {
                conn.publish_in_flight(id, bytes, true);
            }
        }
        Ok(())
    }

    /// Attaches a connection to its session. Returns whether the session already existed, and the packets to send
    /// after CONNACK, each with its packet id: what was not acknowledged, then what was queued while offline.
    fn open_session(&self, conn: &Arc<Conn>, clean_start: bool) -> (bool, Vec<(u16, Vec<u8>)>) {
        let mut live = self.live.lock().unwrap();
        let mut subs = self.subs.lock().unwrap();
        // Session takeover: the server closes the older connection of the same client id (MQTT 3.1.1, 3.1.4).
        if let Some(old) = live.insert(conn.id.clone(), Arc::clone(conn)) {
            subs.retain(|s| !Arc::ptr_eq(&s.conn, &old));
            old.end(0x8E);
        }
        self.state.mqtt_connected.store(live.len(), Ordering::Relaxed);
        self.expire_sessions();
        let mut sessions = self.sessions.lock().unwrap();
        // 3.1.1: kept unless the session is clean. 5: clean start discards, the interval says whether to keep.
        let expiry = conn.v5().then(|| conn.expiry.load(Ordering::Relaxed));
        let keep = expiry.map_or(!clean_start, |seconds| seconds > 0);
        if clean_start && sessions.remove(&conn.id).is_some() {
            self.save_sessions_quietly(&sessions);
        }
        if sessions.get(&conn.id).is_some_and(|s| s.user != conn.user) {
            sessions.remove(&conn.id);
        }
        let present = sessions.contains_key(&conn.id);
        if !present && (!keep || sessions.len() >= self.state.max_sessions) {
            return (false, Vec::new()); // nothing is kept
        }
        conn.persistent.store(true, Ordering::Relaxed);
        let session = sessions.entry(conn.id.clone()).or_default();
        session.user = conn.user.clone();
        session.online = true;
        session.offline_since = 0;
        let expiry_changed = session.expiry != expiry;
        session.expiry = expiry;
        for (filter, qos, options, identifier) in &session.subs {
            subs.push(Subscription { conn: Arc::clone(conn), filter: filter.clone(), qos: *qos, options: *options, identifier: *identifier });
        }
        // New ids must not collide with those in flight.
        let highest = session.inflight.iter().map(|f| u64::from(f.id)).max().unwrap_or(0);
        conn.packet_ids.store(highest, Ordering::Relaxed);
        let before = session.inflight.len();
        let mut send = Vec::new();
        // What has expired meanwhile, or is now too large, is forgotten.
        session.inflight.retain_mut(|f| {
            let bytes = f.packet(conn, true);
            f.unsent = false;
            bytes.map(|bytes| send.push((f.id, bytes))).is_some()
        });
        let queued = std::mem::take(&mut session.pending);
        let changed = !queued.is_empty() || before != session.inflight.len() || expiry_changed;
        for message in queued {
            if conn.publish_packet(&message, message.qos, 1, false).is_none() {
                continue;
            }
            let tracked = session.track(conn, message);
            if let Some(bytes) = tracked.packet(conn, false) {
                send.push((tracked.id, bytes));
            }
        }
        if present && !changed {
            self.note_presence(&sessions, &conn.id, 0);
        } else {
            self.save_sessions_quietly(&sessions);
        }
        (present, send)
    }

    /// Updates the message in flight with this id: `done` removes it, otherwise PUBREC was received.
    fn acknowledge(&self, conn: &Conn, id: u16, qos: u8, done: bool) {
        if !conn.persistent() {
            return;
        }
        let mut sessions = self.sessions.lock().unwrap();
        let Some(session) = sessions.get_mut(&conn.id) else { return };
        let Some(i) = session.inflight.iter().position(|f| f.id == id && f.message.qos == qos) else { return };
        if done {
            session.inflight.remove(i);
        } else {
            session.inflight[i].released = true;
        }
        let line = format!("{} {} {id}\n", if done { 'D' } else { 'R' }, crate::b64_encode(conn.id.as_bytes()));
        if let Err(e) = self.append_session_lines(&sessions, &line, !done) {
            eprintln!("could not save MQTT sessions: {e}");
        }
    }

    /// Appends changes to the sessions file, rewriting it whole now and then so that it does not only grow.
    fn append_session_lines(&self, sessions: &HashMap<String, Session>, lines: &str, durable: bool) -> io::Result<()> {
        let path = &self.state.sessions_file;
        if path.as_os_str().is_empty() {
            return Ok(());
        }
        if self.appended.fetch_add(1, Ordering::Relaxed) >= 5000 || !path.exists() {
            return self.save_sessions(sessions);
        }
        let mut f = std::fs::OpenOptions::new().append(true).open(path)?;
        f.write_all(lines.as_bytes())?;
        if durable {
            f.sync_data()?;
        }
        Ok(())
    }

    /// Ends a connection: sessions that are not kept are forgotten; the others keep their subscriptions and go offline.
    fn close_session(&self, conn: &Arc<Conn>) {
        let mut live = self.live.lock().unwrap();
        let mut subs = self.subs.lock().unwrap();
        // A connection that was taken over leaves the session to the newer one.
        if !live.get(&conn.id).is_some_and(|c| Arc::ptr_eq(c, conn)) {
            subs.retain(|s| !Arc::ptr_eq(&s.conn, conn));
            return;
        }
        live.remove(&conn.id);
        self.state.mqtt_connected.store(live.len(), Ordering::Relaxed);
        let mine: Vec<(String, u8, u8, u32)> = subs.iter().filter(|s| Arc::ptr_eq(&s.conn, conn)).map(|s| (s.filter.clone(), s.qos, s.options, s.identifier)).collect();
        subs.retain(|s| !Arc::ptr_eq(&s.conn, conn));
        let mut sessions = self.sessions.lock().unwrap();
        // MQTT 5, interval 0: the session ends here.
        if !conn.persistent() || (conn.v5() && conn.expiry.load(Ordering::Relaxed) == 0) {
            if sessions.remove(&conn.id).is_some() {
                self.save_sessions_quietly(&sessions);
            }
        } else if let Some(session) = sessions.get_mut(&conn.id) {
            session.subs = mine;
            session.online = false;
            session.offline_since = crate::now_ms();
            let since = session.offline_since;
            // What the receive maximum held back was never sent.
            let held: Vec<u16> = conn.flight.lock().unwrap().waiting.iter().map(|w| w.0).collect();
            session.inflight.iter_mut().filter(|f| held.contains(&f.id)).for_each(|f| f.unsent = true);
            let changed = conn.v5() && session.expiry != Some(conn.expiry.load(Ordering::Relaxed));
            if changed {
                session.expiry = Some(conn.expiry.load(Ordering::Relaxed));
                self.save_sessions_quietly(&sessions);
            } else {
                self.note_presence(&sessions, &conn.id, since);
            }
        }
    }

    fn note_presence(&self, sessions: &HashMap<String, Session>, client: &str, since: u64) {
        let line = format!("O {} {since}\n", crate::b64_encode(client.as_bytes()));
        if let Err(e) = self.append_session_lines(sessions, &line, true) {
            eprintln!("could not save MQTT sessions: {e}");
        }
    }

    /// Forgets the kept sessions whose client has been away longer than the expiry, when one is set.
    fn expire_sessions(&self) {
        let cap = self.state.session_expiry_ms;
        let now = crate::now_ms();
        let mut sessions = self.sessions.lock().unwrap();
        let before = sessions.len();
        sessions.retain(|_, s| s.online || s.expiry_ms(cap).is_none_or(|limit| now.saturating_sub(s.offline_since) <= limit));
        if sessions.len() != before {
            self.save_sessions_quietly(&sessions);
        }
    }

    /// True when this connection may add `filter`: it already has it, or it is below the subscription limit.
    fn has_room_for(&self, conn: &Arc<Conn>, filter: &str) -> bool {
        let subs = self.subs.lock().unwrap();
        let mine = subs.iter().filter(|s| Arc::ptr_eq(&s.conn, conn));
        let (count, known) = mine.fold((0, false), |(n, k), s| (n + 1, k || s.filter == filter));
        known || count < MAX_SUBSCRIPTIONS_PER_CONNECTION
    }

    /// Adds or replaces a subscription. Returns whether the connection had it already.
    fn subscribe(&self, conn: &Arc<Conn>, filter: &str, qos: u8, options: u8, identifier: u32) -> bool {
        let live = self.live.lock().unwrap();
        if !live.get(&conn.id).is_some_and(|c| Arc::ptr_eq(c, conn)) {
            return false;
        }
        let mut subs = self.subs.lock().unwrap();
        let before = subs.len();
        subs.retain(|s| !(Arc::ptr_eq(&s.conn, conn) && s.filter == filter));
        let existed = subs.len() != before;
        subs.push(Subscription { conn: Arc::clone(conn), filter: filter.to_string(), qos, options, identifier });
        if conn.persistent() {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(session) = sessions.get_mut(&conn.id) {
                session.subs.retain(|(f, ..)| f != filter);
                session.subs.push((filter.to_string(), qos, options, identifier));
                self.save_sessions_quietly(&sessions);
            }
        }
        existed
    }

    /// Returns whether there was such a subscription.
    fn unsubscribe(&self, conn: &Arc<Conn>, filter: &str) -> bool {
        let live = self.live.lock().unwrap();
        if !live.get(&conn.id).is_some_and(|c| Arc::ptr_eq(c, conn)) {
            return false;
        }
        let mut subs = self.subs.lock().unwrap();
        let before = subs.len();
        subs.retain(|s| !(Arc::ptr_eq(&s.conn, conn) && s.filter == filter));
        let existed = subs.len() != before;
        if conn.persistent() {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(session) = sessions.get_mut(&conn.id) {
                session.subs.retain(|(f, ..)| f != filter);
                self.save_sessions_quietly(&sessions);
            }
        }
        existed
    }

    /// Writes all persistent sessions to the sessions file: a full snapshot, replaced atomically.
    fn save_sessions(&self, sessions: &HashMap<String, Session>) -> io::Result<()> {
        let path = &self.state.sessions_file;
        if path.as_os_str().is_empty() {
            return Ok(());
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(".tmp");
        let tmp = std::path::PathBuf::from(tmp);
        {
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(encode_sessions(sessions).as_bytes())?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, path)?;
        self.appended.store(0, Ordering::Relaxed);
        Ok(())
    }

    /// As `save_sessions`, for call sites that cannot return an error. A failure is reported on stderr.
    fn save_sessions_quietly(&self, sessions: &HashMap<String, Session>) {
        if let Err(e) = self.save_sessions(sessions) {
            eprintln!("could not save MQTT sessions: {e}");
        }
    }

    fn next_anonymous_id(&self) -> String {
        format!("anon-{}", self.anonymous.fetch_add(1, Ordering::Relaxed))
    }
}

/// Random bytes; zeros if the system has none, which `ScramExchange` users must not accept (see `start_scram`).
fn random<const N: usize>() -> [u8; N] {
    let mut bytes = [0; N];
    let _ = ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut bytes);
    bytes
}

fn authentication_data(data: &str) -> Vec<u8> {
    let mut list = Vec::new();
    props::put_string(&mut list, props::AUTHENTICATION_METHOD, SCRAM);
    props::put_string(&mut list, props::AUTHENTICATION_DATA, data);
    list
}

fn auth_packet(reason: u8, data: &str) -> Vec<u8> {
    let list = authentication_data(data);
    let mut body = vec![reason];
    body.extend(encode_remaining(list.len()));
    body.extend(list);
    packet(AUTH << 4, &body)
}

/// The reason, method and data of an AUTH packet.
fn read_auth(body: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let reason = *body.first()?;
    let list = props::read(Cursor::new(&body[1..]).properties().ok()?)?;
    let text = |id| props::value(&list, id).and_then(|v| v.get(2..)).unwrap_or_default();
    Some((reason, text(props::AUTHENTICATION_METHOD), text(props::AUTHENTICATION_DATA)))
}

impl Broker {
    fn start_scram(&self, client_first: &[u8]) -> Option<ScramExchange> {
        let users = self.users.as_ref()?;
        let nonce: [u8; 18] = random();
        if nonce == [0; 18] {
            return None; // no random numbers: nobody gets in this way
        }
        ScramExchange::start(client_first, |user| users.get(user).map(String::as_str), &self.scram_secret, &nonce)
    }
}

/// AUTH on an open connection: the same user proves itself again.
fn reauthenticate(broker: &Broker, conn: &Conn, body: &[u8]) -> io::Result<()> {
    let auth = read_auth(body).filter(|(_, method, _)| conn.scram && *method == SCRAM.as_bytes());
    let Some((reason, _, data)) = auth else { return Err(refusal(0x8C, "this connection did not authenticate with that method")) };
    let mut under_way = conn.reauthentication.lock().unwrap();
    let failed = || refusal(0x87, "authentication failed");
    match reason {
        0x19 if under_way.is_none() => {
            let scram = broker.start_scram(data).filter(|s| s.user == conn.user).ok_or_else(failed)?;
            conn.send(&auth_packet(0x18, &scram.challenge))?;
            *under_way = Some(scram);
            Ok(())
        }
        0x18 => {
            let signature = under_way.take().and_then(|s| s.finish(data)).ok_or_else(failed)?;
            conn.send(&auth_packet(0x00, &signature))
        }
        _ => Err(failed()),
    }
}

/// Handles one packet. Returns Ok(false) when the client asked to disconnect.
fn handle(broker: &Broker, conn: &Arc<Conn>, p: Packet) -> io::Result<bool> {
    // MQTT 5 acknowledgements may carry a reason code: 0x80 and above is a failure.
    let failed = |p: &Packet| conn.v5() && p.body.get(2).is_some_and(|reason| *reason >= 0x80);
    match p.kind {
        PUBLISH => {
            handle_publish(broker, conn, &p)?;
            Ok(true)
        }
        PUBACK => {
            let id = Cursor::new(&p.body).u16()?;
            broker.acknowledge(conn, id, 1, true);
            conn.completed(id);
            Ok(true)
        }
        PUBREC => {
            // Subscriber received our QoS 2 delivery: release it, unless it refused the message.
            let id = Cursor::new(&p.body).u16()?;
            if failed(&p) {
                broker.acknowledge(conn, id, 2, true);
                conn.completed(id);
            } else {
                broker.acknowledge(conn, id, 2, false);
                conn.send(&packet((PUBREL << 4) | 0x02, &id.to_be_bytes()))?;
            }
            Ok(true)
        }
        PUBREL => {
            if p.flags != 0x02 {
                return Err(invalid("PUBREL flags must be 0x02"));
            }
            let mut c = Cursor::new(&p.body);
            let id = c.u16()?;
            conn.inbound_qos2.lock().unwrap().remove(&id);
            conn.send(&packet(PUBCOMP << 4, &id.to_be_bytes()))?;
            Ok(true)
        }
        PUBCOMP => {
            let id = Cursor::new(&p.body).u16()?;
            broker.acknowledge(conn, id, 2, true);
            conn.completed(id);
            Ok(true)
        }
        SUBSCRIBE => {
            handle_subscribe(broker, conn, &p)?;
            Ok(true)
        }
        UNSUBSCRIBE => {
            if p.flags != 0x02 {
                return Err(invalid("UNSUBSCRIBE flags must be 0x02"));
            }
            let mut c = Cursor::new(&p.body);
            let id = c.u16()?;
            if conn.v5() {
                c.properties()?;
            }
            let mut reasons = Vec::new();
            while !c.at_end() {
                let filter = c.string()?;
                reasons.push(if broker.unsubscribe(conn, &filter) { 0x00 } else { 0x11 });
            }
            let mut body = id.to_be_bytes().to_vec();
            if conn.v5() {
                body.push(0); // no properties
                body.extend(reasons);
            }
            conn.send(&packet(0xB0, &body))?; // UNSUBACK
            Ok(true)
        }
        PINGREQ => {
            conn.send(&[0xD0, 0x00])?;
            Ok(true)
        }
        DISCONNECT => {
            handle_disconnect(conn, &p.body)?;
            Ok(false)
        }
        AUTH if conn.v5() => {
            reauthenticate(broker, conn, &p.body)?;
            Ok(true)
        }
        CONNECT => Err(invalid("second CONNECT on the same connection")),
        _ => Err(invalid("packet type not supported")),
    }
}

/// A clean disconnect discards the last will; MQTT 5 may ask for it, and may change the session expiry.
fn handle_disconnect(conn: &Conn, body: &[u8]) -> io::Result<()> {
    if !conn.v5() || body.first().is_none_or(|reason| *reason == 0) {
        conn.will.lock().unwrap().take();
    }
    if !conn.v5() || body.len() < 2 {
        return Ok(());
    }
    let list = props::read(Cursor::new(&body[1..]).properties()?).ok_or_else(|| invalid("malformed properties"))?;
    if let Some(expiry) = props::number(&list, props::SESSION_EXPIRY) {
        if expiry != 0 && conn.expiry.load(Ordering::Relaxed) == 0 {
            return Err(invalid("the session expiry interval was 0 and cannot be changed now"));
        }
        conn.expiry.store(expiry, Ordering::Relaxed);
    }
    Ok(())
}

fn handle_publish(broker: &Broker, conn: &Arc<Conn>, p: &Packet) -> io::Result<()> {
    let qos = (p.flags >> 1) & 0x03;
    if qos == 3 {
        return Err(invalid("PUBLISH QoS 3 is not valid"));
    }
    let mut c = Cursor::new(&p.body);
    let mut topic = c.string()?;
    let id = if qos > 0 { Some(c.u16()?) } else { None };
    let list = if conn.v5() { props::read(c.properties()?).ok_or_else(|| invalid("malformed properties"))? } else { Vec::new() };
    let payload = c.rest().to_vec();
    if props::value(&list, props::SUBSCRIPTION_IDENTIFIER).is_some() {
        return Err(invalid("a client does not send subscription identifiers"));
    }
    if let Some(alias) = props::number(&list, props::TOPIC_ALIAS) {
        let alias = alias as u16;
        if alias == 0 || alias > TOPIC_ALIAS_MAXIMUM {
            return Err(refusal(0x94, "topic alias out of range"));
        }
        let mut aliases = conn.aliases.lock().unwrap();
        if topic.is_empty() {
            topic = aliases.get(&alias).cloned().ok_or_else(|| invalid("unknown topic alias"))?;
        } else {
            aliases.insert(alias, topic.clone());
        }
    }
    if !is_valid_topic_name(&topic) {
        return Err(invalid("invalid topic name"));
    }
    // A denied publish is dropped: not delivered and not logged. 3.1.1 still acknowledges, 5 says "not authorized".
    let allowed = broker.state.acl.read().unwrap().is_allowed(&conn.user, Action::Publish, &topic);
    let retain = p.flags & 0x01 != 0;
    let forward = || -> io::Result<()> {
        if !allowed {
            return Ok(());
        }
        let travelling = props::travelling(&list, retain, broker.origin(conn), qos);
        broker.publish(&topic, &payload, qos, &travelling)?;
        if retain {
            broker.state.set_retained_with(&topic, &payload, None, &travelling)?;
        }
        Ok(())
    };
    let denied = conn.v5() && !allowed;
    let acknowledgement = |kind: u8, id: u16| {
        let mut body = id.to_be_bytes().to_vec();
        if denied {
            body.push(0x87);
        }
        packet(kind << 4, &body)
    };
    match (qos, id) {
        (2, Some(id)) => {
            // Exactly once: the first PUBLISH with this id is delivered, a repeat before PUBREL is not.
            let first_time = !denied && {
                let mut inbound = conn.inbound_qos2.lock().unwrap();
                if inbound.len() >= MAX_INBOUND_QOS2 && !inbound.contains(&id) {
                    return Err(refusal(0x93, "too many QoS 2 publishes waiting for PUBREL"));
                }
                inbound.insert(id)
            };
            if first_time {
                forward()?;
            }
            conn.send(&acknowledgement(PUBREC, id))?;
        }
        _ => {
            forward()?;
            if let Some(id) = id {
                conn.send(&acknowledgement(PUBACK, id))?;
            }
        }
    }
    Ok(())
}

fn handle_subscribe(broker: &Broker, conn: &Arc<Conn>, p: &Packet) -> io::Result<()> {
    if p.flags != 0x02 {
        return Err(invalid("SUBSCRIBE flags must be 0x02"));
    }
    let v5 = conn.v5();
    let mut c = Cursor::new(&p.body);
    let id = c.u16()?;
    let mut identifier = 0;
    if v5 {
        let list = props::read(c.properties()?).ok_or_else(|| invalid("malformed properties"))?;
        let mut given = list.iter().filter(|p| p.0 == props::SUBSCRIPTION_IDENTIFIER).map(|p| props::variable(p.1));
        if let Some(value) = given.next() {
            identifier = value;
            if identifier == 0 || given.next().is_some() {
                return Err(invalid("one subscription identifier, not zero"));
            }
        }
    }
    let failure = |reason: u8| if v5 { reason } else { 0x80 };
    let mut codes = Vec::new();
    let mut replay = Vec::new();
    while !c.at_end() {
        let filter = c.string()?;
        let byte = c.u8()?;
        let (requested, options) = if v5 {
            if byte & 0xC0 != 0 || byte & 0x03 == 3 || byte & 0x30 == 0x30 {
                return Err(invalid("invalid subscription options"));
            }
            (byte & 0x03, byte & 0x3C)
        } else {
            (byte, 0)
        };
        let shared = filter.starts_with(SHARE_PREFIX);
        if shared && options & NO_LOCAL != 0 {
            return Err(invalid("no local is not allowed on a shared subscription"));
        }
        let inner = if shared { shared_filter(&filter) } else { Some(filter.as_str()) };
        codes.push(if inner.is_none_or(|f| !is_valid_filter(f)) || requested > 2 {
            failure(0x8F)
        } else if !broker.state.acl.read().unwrap().is_allowed(&conn.user, Action::Subscribe, inner.unwrap_or_default()) {
            failure(0x87)
        } else if !broker.has_room_for(conn, &filter) {
            failure(0x97)
        } else {
            let existed = broker.subscribe(conn, &filter, requested, options, identifier);
            // Retain handling: 0 always, 1 only for a new subscription, 2 never. A shared subscription gets none.
            let handling = (options >> 4) & 0x03;
            if !shared && (handling == 0 || (handling == 1 && !existed)) {
                replay.push((filter, options, requested));
            }
            requested
        });
    }
    if codes.is_empty() {
        return Err(invalid("SUBSCRIBE without topic filters"));
    }
    let mut body = id.to_be_bytes().to_vec();
    if v5 {
        body.push(0); // no properties
    }
    body.extend(codes);
    conn.send(&packet(0x90, &body))?; // SUBACK
    // Retained messages go out after the SUBACK, with the retain flag set.
    for (filter, options, granted) in &replay {
        for (topic, Kept { payload, mut properties, at_ms, .. }) in broker.state.retained_for(filter) {
            if options & NO_LOCAL != 0 && props::marks(&properties).1 == Some(conn.id.as_str()) {
                continue;
            }
            let qos = (*granted).min(props::retained_qos(&properties));
            if identifier != 0 {
                props::put_identifiers(&mut properties, &[identifier]);
            }
            broker.send_to(conn, Queued { topic, payload, qos, retain: true, properties, at_ms }, true)?;
        }
    }
    Ok(())
}

/// Reads the retained-message file: the last line for each topic wins, and an empty payload clears the topic. A line
/// cut short by a stop is dropped, and the file is rewritten with one line for each topic.
pub(crate) fn load_retained(path: &std::path::Path) -> HashMap<String, Kept> {
    let mut map = HashMap::new();
    let Ok(text) = std::fs::read_to_string(path) else { return map };
    for line in text.split_inclusive('\n').filter_map(|l| l.strip_suffix('\n')) {
        // `topic<TAB>payload[<TAB>time<TAB>key]`; lines written before lack the last two.
        let mut fields = line.trim_end_matches('\r').split('\t');
        let (Some(topic), Some(encoded)) = (fields.next(), fields.next()) else { continue };
        if encoded.is_empty() {
            map.remove(topic);
        } else if let Some(payload) = crate::b64_decode(encoded) {
            let at_ms = fields.next().and_then(|t| t.parse().ok()).unwrap_or(0);
            let key = fields.next().filter(|k| *k != "-").and_then(crate::b64_decode).and_then(|k| String::from_utf8(k).ok());
            let properties = fields.next().and_then(crate::b64_decode).unwrap_or_default();
            map.insert(topic.to_string(), Kept { payload, key, at_ms, properties });
        }
    }
    if let Err(e) = write_retained(path, &map) {
        eprintln!("mqtt: cannot rewrite the retained messages: {e}");
    }
    map
}

fn retained_line(topic: &str, kept: Option<&Kept>) -> String {
    match kept {
        None => format!("{topic}\t\n"),
        Some(k) => {
            let key = k.key.as_ref().map_or_else(|| "-".to_string(), |k| crate::b64_encode(k.as_bytes()));
            let more = if k.properties.is_empty() { String::new() } else { format!("\t{}", crate::b64_encode(&k.properties)) };
            format!("{topic}\t{}\t{}\t{key}{more}\n", crate::b64_encode(&k.payload), k.at_ms)
        }
    }
}

fn write_retained(path: &std::path::Path, map: &HashMap<String, Kept>) -> io::Result<()> {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".tmp");
    let mut file = std::fs::File::create(&temporary)?;
    for (topic, kept) in map {
        file.write_all(retained_line(topic, Some(kept)).as_bytes())?;
    }
    file.sync_all()?;
    drop(file);
    std::fs::rename(&temporary, path)
}

impl State {
    /// Stores (or clears, for an empty payload) the retained message of a topic, and journals it.
    pub(crate) fn store_retained(&self, topic: &str, kept: Kept) -> io::Result<()> {
        {
            let map = &mut self.retained.lock().unwrap().map;
            if kept.payload.is_empty() {
                map.remove(topic);
            } else {
                map.insert(topic.to_string(), kept);
            }
        }
        let path = &self.retained_file;
        if path.as_os_str().is_empty() {
            return Ok(());
        }
        // One writer at a time, writing what the map holds now: the file ends like the map.
        let mut retained = self.retained.lock().unwrap();
        let line = retained_line(topic, retained.map.get(topic));
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if retained.lines >= 2 * retained.map.len() + 1000 {
            write_retained(path, &retained.map)?;
            retained.lines = retained.map.len();
        } else {
            let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
            f.write_all(line.as_bytes())?;
            f.sync_all()?;
            retained.lines += 1;
        }
        Ok(())
    }
}

/// Session file format, one record per line, text fields in base64:
///   `C <client>`               starts a session
///   `U <user>`                 the user that owns it (empty for anonymous)
///   `S <qos> <filter> [options]`  a subscription of the session (options: MQTT 5)
///   `E <seconds>`              MQTT 5 session expiry interval
///   `M <qos> <topic> <payload>` a message waiting for the client (payload may be empty)
///   `F <client> <id> <qos> <topic> <payload>`  sent, not acknowledged
///   `M` and `F` end with `<retain> <properties> <time>` for a retained or MQTT 5 message
///   `R <client> <id>`          PUBREC received for it
///   `D <client> <id>`          acknowledged
fn encode_sessions(sessions: &HashMap<String, Session>) -> String {
    let mut out = String::new();
    for (client, session) in sessions {
        out.push_str(&format!("C {}\n", crate::b64_encode(client.as_bytes())));
        out.push_str(&format!("U {}\n", crate::b64_encode(session.user.as_bytes())));
        out.push_str(&format!("O {} {}\n", crate::b64_encode(client.as_bytes()), session.offline_since));
        if let Some(expiry) = session.expiry {
            out.push_str(&format!("E {expiry}\n"));
        }
        for (filter, qos, options, identifier) in &session.subs {
            let more = match (*options, *identifier) {
                (0, 0) => String::new(),
                (options, 0) => format!(" {options}"),
                (options, identifier) => format!(" {options} {identifier}"),
            };
            out.push_str(&format!("S {qos} {}{more}\n", crate::b64_encode(filter.as_bytes())));
        }
        for m in &session.pending {
            out.push_str(&format!("M {} {} {}{}\n", m.qos, crate::b64_encode(m.topic.as_bytes()), crate::b64_encode(&m.payload), m.more()));
        }
        for message in &session.inflight {
            out.push_str(&message.line(client));
        }
    }
    out
}

/// Reads the sessions file written by `encode_sessions`. Sessions are loaded offline.
fn load_sessions(path: &std::path::Path) -> HashMap<String, Session> {
    let mut sessions: HashMap<String, Session> = HashMap::new();
    let Ok(text) = std::fs::read_to_string(path) else { return sessions };
    let mut current: Option<String> = None;
    let text_of = |s: &str| crate::b64_decode(s).and_then(|b| String::from_utf8(b).ok());
    for line in text.lines() {
        let mut fields: Vec<&str> = line.split(' ').collect();
        // What a retained or MQTT 5 message carries besides.
        let mut more = (false, Vec::new(), 0u64);
        let long = match fields.first() {
            Some(&"M") => fields.len() == 7,
            Some(&"F") => fields.len() == 9,
            _ => false,
        };
        if long {
            let tail = fields.split_off(fields.len() - 3);
            let (Some(properties), Ok(at)) = (crate::b64_decode(tail[1]), tail[2].parse()) else { continue };
            more = (tail[0] == "1", properties, at);
        }
        match fields.as_slice() {
            ["C", client] => {
                let Some(client) = text_of(client) else { current = None; continue };
                sessions.entry(client.clone()).or_default();
                current = Some(client);
            }
            ["U", user] => {
                if let (Some(client), Some(user)) = (&current, text_of(user)) {
                    sessions.get_mut(client).unwrap().user = user;
                }
            }
            ["S", qos, filter, ref options @ ..] => {
                if let (Some(client), Ok(qos), Some(filter)) = (&current, qos.parse::<u8>(), text_of(filter)) {
                    let identifier = options.get(1).and_then(|i| i.parse().ok()).unwrap_or(0);
                    let options = options.first().and_then(|o| o.parse().ok()).unwrap_or(0);
                    sessions.get_mut(client).unwrap().subs.push((filter, qos, options, identifier));
                }
            }
            ["E", seconds] => {
                if let (Some(client), Ok(seconds)) = (&current, seconds.parse()) {
                    sessions.get_mut(client).unwrap().expiry = Some(seconds);
                }
            }
            ["M", qos, topic, payload] => {
                if let (Some(client), Ok(qos), Some(topic), Some(payload)) = (&current, qos.parse::<u8>(), text_of(topic), crate::b64_decode(payload)) {
                    let (retain, properties, at_ms) = more;
                    sessions.get_mut(client).unwrap().pending.push_back(Queued { topic, payload, qos, retain, properties, at_ms });
                }
            }
            ["F", client, id, qos, topic, payload] => {
                if let (Some(client), Ok(id), Ok(qos), Some(topic), Some(payload)) =
                    (text_of(client), id.parse(), qos.parse(), text_of(topic), crate::b64_decode(payload))
                {
                    if let Some(session) = sessions.get_mut(&client) {
                        let (retain, properties, at_ms) = more;
                        let message = Queued { topic, payload, qos, retain, properties, at_ms };
                        session.inflight.push(InFlight { id, released: false, unsent: false, message });
                    }
                }
            }
            ["O", client, since] => {
                if let (Some(client), Ok(since)) = (text_of(client), since.parse()) {
                    if let Some(session) = sessions.get_mut(&client) {
                        session.offline_since = since;
                    }
                }
            }
            [kind @ ("R" | "D"), client, id] => {
                if let (Some(client), Ok(id)) = (text_of(client), id.parse::<u16>()) {
                    if let Some(session) = sessions.get_mut(&client) {
                        if let Some(i) = session.inflight.iter().position(|f| f.id == id) {
                            if *kind == "D" {
                                session.inflight.remove(i);
                            } else {
                                session.inflight[i].released = true;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    // Connected when the server stopped: away from now.
    let now = crate::now_ms();
    sessions.values_mut().filter(|s| s.offline_since == 0).for_each(|s| s.offline_since = now);
    sessions
}

/// The read side of a connection, plain or TLS.
pub(crate) enum ConnReader {
    Plain(TcpStream),
    Tls(LinkReader),
}

impl ConnReader {
    pub(crate) fn set_timeout(&self, limit: Option<Duration>) {
        let _ = match self {
            ConnReader::Plain(socket) => socket.set_read_timeout(limit),
            ConnReader::Tls(reader) => reader.set_read_timeout(limit),
        };
    }
}

impl Read for ConnReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        match self {
            ConnReader::Plain(socket) => socket.read(out),
            ConnReader::Tls(reader) => reader.read(out),
        }
    }
}

fn serve_connection(stream: TcpStream, broker: Arc<Broker>) {
    let _ = stream.set_nodelay(true);
    // Used only to close the connection. Timeouts are set on the handles that actually read and write:
    // on Windows a timeout set on one duplicate of a socket does not apply to another.
    let Ok(control) = stream.try_clone() else { return };
    let (out, reader): (Out, ConnReader) = match broker.tls.clone() {
        None => {
            let Ok(write_half) = stream.try_clone() else { return };
            let _ = write_half.set_write_timeout(Some(WRITE_TIMEOUT));
            (Out::Plain(Mutex::new(write_half)), ConnReader::Plain(stream))
        }
        Some(config) => {
            let Ok(read_socket) = stream.try_clone() else { return };
            let _ = stream.set_write_timeout(Some(WRITE_TIMEOUT));
            let Ok(link) = Link::new(config, stream) else { return };
            let link = Arc::new(link);
            (Out::Tls(Arc::clone(&link)), ConnReader::Tls(LinkReader::new(link, read_socket)))
        }
    };
    // Applies to the TLS handshake and the CONNECT packet: an idle connection does not keep a thread.
    reader.set_timeout(Some(CONNECT_TIMEOUT));
    let mut reader = BufReader::new(reader);
    let first = match read_packet(&mut reader) {
        Ok(p) if p.kind == CONNECT => p,
        _ => return,
    };
    // A protocol level this broker does not speak is told so before the connection closes.
    let level = first.body.get(2 + 4).copied().filter(|_| first.body.starts_with(b"\x00\x04MQTT"));
    if let Some(level) = level.filter(|l| *l != 4 && *l != 5) {
        let _ = out.write(if level > 5 { &[0x20, 0x03, 0x00, 0x84, 0x00] } else { &[0x20, 0x02, 0x00, 0x01] });
        return;
    }
    let Ok(mut connect) = parse_connect(&first.body) else { return };
    let v5 = connect.level == 5;
    // CONNACK with the return code of 3.1.1 or the reason code of 5; then the connection closes.
    let refuse = |code: u8, reason: u8| {
        let _ = out.write(&if v5 { vec![0x20, 0x03, 0x00, reason, 0x00] } else { vec![0x20, 0x02, 0x00, code] });
    };
    let Some(list) = props::read(&connect.properties) else { return };
    let text = |id| props::value(&list, id).and_then(|v| v.get(2..)).map(<[u8]>::to_vec);
    let method = text(props::AUTHENTICATION_METHOD);
    let client_first = text(props::AUTHENTICATION_DATA).unwrap_or_default();
    if method.as_ref().is_some_and(|m| m != SCRAM.as_bytes() || broker.users.is_none()) {
        return refuse(0x05, 0x8C);
    }
    let expiry = props::number(&list, props::SESSION_EXPIRY).unwrap_or(0);
    let receive_maximum = props::number(&list, props::RECEIVE_MAXIMUM).unwrap_or(65_535) as usize;
    let max_packet = props::number(&list, props::MAXIMUM_PACKET_SIZE).map_or(usize::MAX, |n| n as usize);
    let alias_maximum = props::number(&list, props::TOPIC_ALIAS_MAXIMUM).unwrap_or(0) as u16;
    let response_information = props::number(&list, props::REQUEST_RESPONSE_INFORMATION) == Some(1);
    drop(list);
    let mut signature = None;
    if method.is_some() {
        let Some(scram) = broker.start_scram(&client_first) else { return refuse(0x05, 0x86) };
        if out.write(&auth_packet(0x18, &scram.challenge)).is_err() {
            return;
        }
        let answer = read_packet(&mut reader).ok().filter(|p| p.kind == AUTH);
        signature = answer.as_ref().and_then(|p| read_auth(&p.body)).filter(|(reason, m, _)| *reason == 0x18 && *m == SCRAM.as_bytes()).and_then(|(_, _, data)| scram.finish(data));
        if signature.is_none() || connect.username.as_ref().is_some_and(|named| *named != scram.user) {
            return refuse(0x05, 0x86);
        }
        // From here on the session and the ACL know this user.
        connect.username = Some(scram.user);
    } else if !broker.authenticate(&connect) {
        return refuse(0x04, 0x86); // bad user name or password
    }
    if !v5 && connect.client_id.is_empty() && !connect.clean_session {
        // A persistent session needs a client id: return code 2, identifier rejected.
        return refuse(0x02, 0x85);
    }
    if receive_maximum == 0 || max_packet == 0 {
        return refuse(0x02, 0x82);
    }
    let Ok(socket) = control.try_clone() else { return };
    let assigned = connect.client_id.is_empty();
    let id = if assigned { broker.next_anonymous_id() } else { connect.client_id.clone() };
    let keep_alive = connect.keep_alive;
    let user = connect.username.clone().unwrap_or_default();
    let writer_socket = control;
    let (outbound, queued) = sync_channel::<Vec<u8>>(OUTBOUND_CAPACITY);
    thread::spawn(move || {
        let mut aliases = HashMap::new();
        for bytes in queued {
            if bytes.is_empty() || out.write(&alias_publish(bytes, &mut aliases, alias_maximum, max_packet)).is_err() {
                let _ = writer_socket.shutdown(std::net::Shutdown::Both);
                break;
            }
        }
    });
    let conn = Arc::new(Conn {
        id,
        user,
        outbound,
        packet_ids: AtomicU64::new(0),
        will: Mutex::new(connect.will.take()),
        will_properties: std::mem::take(&mut connect.will_properties),
        inbound_qos2: Mutex::new(std::collections::HashSet::new()),
        level: connect.level,
        persistent: AtomicBool::new(false),
        expiry: AtomicU32::new(expiry),
        receive_maximum,
        max_packet,
        flight: Mutex::default(),
        aliases: Mutex::default(),
        scram: signature.is_some(),
        reauthentication: Mutex::default(),
        socket,
    });

    // Keep-alive: the client must send something within 1.5 times the interval.
    let idle_limit = (keep_alive > 0).then(|| Duration::from_millis(keep_alive as u64 * 1500));
    reader.get_ref().set_timeout(idle_limit);
    broker.cancel_will(&conn.id, connect.clean_session);
    let (session_present, to_send) = broker.open_session(&conn, connect.clean_session);
    let answer = if v5 {
        let mut limits = Vec::new();
        props::put(&mut limits, props::MAXIMUM_PACKET_SIZE, &(MAX_PACKET as u32).to_be_bytes());
        props::put(&mut limits, props::TOPIC_ALIAS_MAXIMUM, &TOPIC_ALIAS_MAXIMUM.to_be_bytes());
        props::put(&mut limits, props::RECEIVE_MAXIMUM, &(MAX_INBOUND_QOS2 as u16).to_be_bytes());
        props::put(&mut limits, props::SUBSCRIPTION_IDENTIFIER_AVAILABLE, &[1]);
        props::put(&mut limits, props::SHARED_SUBSCRIPTION_AVAILABLE, &[1]);
        if let Some(signature) = &signature {
            limits.extend(authentication_data(signature));
        }
        if response_information {
            props::put_string(&mut limits, props::RESPONSE_INFORMATION, &format!("reply/{}/", conn.id));
        }
        if assigned {
            props::put_string(&mut limits, props::ASSIGNED_CLIENT_ID, &conn.id);
        }
        let cap = broker.state.session_expiry_ms / 1000;
        if cap > 0 && u64::from(expiry) > cap {
            props::put(&mut limits, props::SESSION_EXPIRY, &(cap as u32).to_be_bytes());
        }
        let mut body = vec![u8::from(session_present), 0x00];
        body.extend(encode_remaining(limits.len()));
        body.extend(limits);
        packet(0x20, &body)
    } else {
        vec![0x20, 0x02, u8::from(session_present), 0x00]
    };
    if conn.send(&answer).is_err() {
        broker.close_session(&conn);
        return;
    }
    for (packet_id, bytes) in to_send {
        conn.offer_publish(packet_id, bytes);
    }
    loop {
        let handled = read_packet(&mut reader).and_then(|p| handle(&broker, &conn, p));
        match handled {
            Ok(true) => {}
            Ok(false) => break,
            Err(e) => {
                if e.kind() != io::ErrorKind::UnexpectedEof {
                    conn.end(reason_of(&e));
                }
                break;
            }
        }
    }
    // Any exit other than DISCONNECT (socket error, keep-alive timeout) publishes the will.
    broker.publish_will(&conn);
    broker.close_session(&conn);
}

/// Accepts MQTT connections until the listener fails. Each connection gets its own thread.
pub fn serve(listener: TcpListener, state: Arc<State>, users: Option<HashMap<String, String>>, tls: Option<Arc<ServerConfig>>, acl: Option<Acl>) {
    let broker = Arc::new(Broker::new(state, users, tls, acl.unwrap_or_else(|| Acl::new(true))));
    // Publishes of the line protocol reach MQTT subscribers too, at the QoS each one subscribed with.
    let weak = Arc::downgrade(&broker);
    broker.state.on_publish(move |topic, payload, qos, properties| {
        if let Some(broker) = weak.upgrade() {
            if let Err(e) = broker.fan_out(topic, payload, qos, properties) {
                eprintln!("could not deliver to MQTT subscribers: {e}");
            }
        }
    });
    // MQTT 5 sessions expire on their own interval, so this runs also without the option.
    let expiry = broker.state.session_expiry_ms;
    let weak = Arc::downgrade(&broker);
    let pause = std::time::Duration::from_millis(if expiry == 0 { 10_000 } else { (expiry / 4).clamp(100, 10_000) });
    thread::spawn(move || {
        while let Some(broker) = weak.upgrade() {
            broker.expire_sessions();
            drop(broker);
            thread::sleep(pause);
        }
    });
    let open = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming().flatten() {
        // Over the limit the new connection is dropped at once; existing clients are not affected.
        let Some(slot) = Slot::take(&open, broker.state.max_connections) else { continue };
        let broker = Arc::clone(&broker);
        thread::spawn(move || {
            serve_connection(stream, broker);
            drop(slot);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use macbeth_log::{groups::Groups, Log, DEFAULT_SEGMENT_BYTES};

    fn state(name: &str) -> Arc<State> {
        let dir = std::env::temp_dir().join(format!("macbeth-mqtt-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        Arc::new(State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap()))
    }

    fn connect_packet(client_id: &str) -> Vec<u8> {
        let mut body = Vec::new();
        put_string(&mut body, "MQTT");
        body.extend([4, 0x02, 0x00, 0x3C]); // level 4, clean session, keep alive 60 s
        put_string(&mut body, client_id);
        packet(0x10, &body)
    }

    fn publish_packet(topic: &str, payload: &[u8], qos: u8, id: u16) -> Vec<u8> {
        let mut body = Vec::new();
        put_string(&mut body, topic);
        if qos > 0 {
            body.extend(id.to_be_bytes());
        }
        body.extend_from_slice(payload);
        packet(0x30 | (qos << 1), &body)
    }

    fn subscribe_packet(id: u16, filter: &str, qos: u8) -> Vec<u8> {
        let mut body = id.to_be_bytes().to_vec();
        put_string(&mut body, filter);
        body.push(qos);
        packet(0x82, &body)
    }

    fn connect(addr: std::net::SocketAddr, client_id: &str) -> TcpStream {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(&connect_packet(client_id)).unwrap();
        let ack = read_packet(&mut s).unwrap();
        assert_eq!(ack.kind, 2);
        assert_eq!(ack.body, vec![0, 0]);
        s
    }

    #[test]
    fn remaining_length_round_trips() {
        for n in [0usize, 127, 128, 16_383, 16_384, 268_435_455] {
            let enc = encode_remaining(n);
            let mut slice: &[u8] = &enc;
            assert_eq!(read_remaining(&mut slice).unwrap(), n);
        }
    }

    #[test]
    fn connect_with_credentials_is_parsed() {
        let mut body = Vec::new();
        put_string(&mut body, "MQTT");
        body.extend([4, 0xC2, 0x00, 0x0A]); // username + password + clean session
        put_string(&mut body, "sensor-1");
        put_string(&mut body, "alice");
        body.extend([0, 3, b's', b'e', b'c']);
        let c = parse_connect(&body).unwrap();
        assert_eq!(c.client_id, "sensor-1");
        assert_eq!(c.keep_alive, 10);
        assert!(parse_connect(&[0, 4, b'X', b'Y', b'Z', b'W', 4, 0, 0, 0, 0, 0]).is_err());
    }

    #[test]
    fn subscribers_receive_matching_publishes_and_puback_is_sent() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("pubsub");
        let st2 = Arc::clone(&st);
        thread::spawn(move || serve(listener, st2, None, None, None));

        let mut sub = connect(addr, "watcher");
        sub.write_all(&subscribe_packet(1, "sensors/#", 1)).unwrap();
        let suback = read_packet(&mut sub).unwrap();
        assert_eq!(suback.kind, 9);
        assert_eq!(suback.body, vec![0, 1, 1]);

        let mut pubr = connect(addr, "sensor");
        pubr.write_all(&publish_packet("sensors/room1", b"21", 0, 0)).unwrap();
        let got = read_packet(&mut sub).unwrap();
        assert_eq!(got.kind, 3);
        assert_eq!(&got.body[..2], &(b"sensors/room1".len() as u16).to_be_bytes());
        assert_eq!(&got.body[2..got.body.len() - 2], b"sensors/room1" as &[u8]);
        assert!(got.body.ends_with(b"21"));

        pubr.write_all(&publish_packet("sensors/room1", b"22", 1, 7)).unwrap();
        let puback = read_packet(&mut pubr).unwrap();
        assert_eq!((puback.kind, puback.body.clone()), (4, vec![0, 7]));

        // The QoS 1 publish is delivered to the subscriber too (with a packet id).
        let qos1_delivery = read_packet(&mut sub).unwrap();
        assert_eq!(qos1_delivery.flags, 0x02);
        // Non-matching topic is not delivered; the next matching one arrives first.
        pubr.write_all(&publish_packet("other/x", b"no", 0, 0)).unwrap();
        pubr.write_all(&publish_packet("sensors/room2", b"23", 0, 0)).unwrap();
        let next = read_packet(&mut sub).unwrap();
        assert!(next.body.windows(13).any(|w| w == b"sensors/room2"));

        // The publishes are durable in the log.
        assert!(st.log.lock().unwrap().next_offset() >= 4);
    }

    #[test]
    fn invalid_filter_is_refused_in_suback() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st2 = state("badfilter");
        thread::spawn(move || serve(listener, st2, None, None, None));
        let mut c = connect(addr, "bad");
        c.write_all(&subscribe_packet(3, "a/#/b", 0)).unwrap();
        let suback = read_packet(&mut c).unwrap();
        assert_eq!(suback.body, vec![0, 3, 0x80]);
    }

    fn b64(data: &[u8]) -> String {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in data.chunks(3) {
            let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
            let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
            for i in 0..4 {
                if i <= chunk.len() {
                    out.push(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    }

    fn hash_for(password: &str) -> String {
        let salt = b"fixed-test-salt!";
        let key = macbeth_core::password::pbkdf2_sha256(password.as_bytes(), salt, 10_000, 32);
        format!("pbkdf2-sha256$10000${}${}", b64(salt), b64(&key))
    }

    fn connect_with_credentials(user: Option<&str>, password: Option<&str>) -> Vec<u8> {
        let mut body = Vec::new();
        put_string(&mut body, "MQTT");
        let mut flags = 0x02u8;
        if user.is_some() {
            flags |= 0x80;
        }
        if password.is_some() {
            flags |= 0x40;
        }
        body.extend([4, flags, 0x00, 0x3C]);
        put_string(&mut body, "client");
        if let Some(u) = user {
            put_string(&mut body, u);
        }
        if let Some(p) = password {
            put_string(&mut body, p);
        }
        packet(0x10, &body)
    }

    fn connack_code(addr: std::net::SocketAddr, connect_bytes: &[u8]) -> u8 {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(connect_bytes).unwrap();
        let ack = read_packet(&mut s).unwrap();
        assert_eq!(ack.kind, 2);
        ack.body[1]
    }

    #[test]
    fn users_file_gates_connect() {
        let users = load_users(&format!("# users\nalice:{}\n", hash_for("s3cret"))).unwrap();
        assert!(load_users("bob plain-text").is_err());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("auth");
        thread::spawn(move || serve(listener, st, Some(users), None, None));

        assert_eq!(connack_code(addr, &connect_with_credentials(Some("alice"), Some("s3cret"))), 0, "right password accepted");
        assert_eq!(connack_code(addr, &connect_with_credentials(Some("alice"), Some("wrong"))), 4, "wrong password refused");
        assert_eq!(connack_code(addr, &connect_with_credentials(Some("mallory"), Some("s3cret"))), 4, "unknown user refused");
        assert_eq!(connack_code(addr, &connect_with_credentials(None, None)), 4, "anonymous refused when users are configured");
    }

    #[test]
    fn acl_drops_denied_publishes_and_refuses_denied_subscriptions() {
        let acl = Acl::parse("default allow\nrule - publish secret/# deny\nrule - subscribe private/# deny\n").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("acl");
        thread::spawn(move || serve(listener, st, None, None, Some(acl)));

        let mut watcher = connect(addr, "watcher");
        watcher.write_all(&subscribe_packet(1, "#", 0)).unwrap();
        assert_eq!(read_packet(&mut watcher).unwrap().body, vec![0, 1, 0]);
        watcher.write_all(&subscribe_packet(2, "private/#", 0)).unwrap();
        assert_eq!(read_packet(&mut watcher).unwrap().body, vec![0, 2, 0x80], "denied subscribe is refused");

        let mut pubr = connect(addr, "publisher");
        pubr.write_all(&publish_packet("secret/key", b"hidden", 0, 0)).unwrap();
        pubr.write_all(&publish_packet("secret/key", b"hidden-qos1", 1, 9)).unwrap();
        let puback = read_packet(&mut pubr).unwrap();
        assert_eq!((puback.kind, puback.body.clone()), (4, vec![0, 9]), "QoS 1 is acknowledged even when denied");
        pubr.write_all(&publish_packet("public/news", b"open", 0, 0)).unwrap();

        let next = read_packet(&mut watcher).unwrap();
        assert!(next.body.windows(11).any(|w| w == b"public/news"), "the denied publishes must not arrive first");
        assert!(!next.body.windows(6).any(|w| w == b"secret"));
    }

    #[test]
    fn the_retained_journal_does_not_grow_with_every_update_and_a_torn_line_is_dropped() {
        let path = std::env::temp_dir().join(format!("macbeth-retained-journal-{}", std::process::id()));
        std::fs::write(&path, "a\tb25l\nb\tdHdv\na\tdHdv\nc\tb2").unwrap();
        let map = load_retained(&path);
        assert_eq!(map.len(), 2);
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), 2, "rewritten with one line for each topic: {text:?}");
        assert!(text.ends_with('\n'));
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn retained_messages_reach_later_subscribers_clear_and_survive_restart() {
        let dir = std::env::temp_dir().join(format!("macbeth-retained-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let file = dir.join("data.retained");
        let make_state = || {
            let st = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap());
            Arc::new(st.with_retained_file(file.clone()))
        };
        let retained_publish = |topic: &str, payload: &[u8]| {
            let mut body = Vec::new();
            put_string(&mut body, topic);
            body.extend_from_slice(payload);
            packet(0x31, &body) // QoS 0, retain flag set
        };

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = make_state();
        thread::spawn(move || serve(listener, st, None, None, None));

        let mut pubr = connect(addr, "setter");
        pubr.write_all(&retained_publish("home/light", b"on")).unwrap();
        pubr.write_all(&retained_publish("home/fan", b"off")).unwrap();
        // Round trip so the broker has processed both publishes before the subscriber connects.
        pubr.write_all(&publish_packet("home/ping", b"x", 1, 1)).unwrap();
        assert_eq!(read_packet(&mut pubr).unwrap().kind, 4);

        let mut late = connect(addr, "late");
        late.write_all(&subscribe_packet(1, "home/#", 0)).unwrap();
        assert_eq!(read_packet(&mut late).unwrap().kind, 9, "SUBACK comes first");
        let mut got = Vec::new();
        for _ in 0..2 {
            let m = read_packet(&mut late).unwrap();
            assert_eq!(m.flags, 0x01, "retained delivery sets the retain flag");
            got.push(String::from_utf8_lossy(&m.body).to_string());
        }
        assert!(got.iter().any(|m| m.contains("home/light") && m.ends_with("on")));
        assert!(got.iter().any(|m| m.contains("home/fan") && m.ends_with("off")));

        // An empty retained publish clears the topic.
        pubr.write_all(&retained_publish("home/light", b"")).unwrap();
        pubr.write_all(&publish_packet("home/ping", b"y", 1, 2)).unwrap();
        assert_eq!(read_packet(&mut pubr).unwrap().kind, 4);

        // After a restart the file gives back only the topic that is still retained.
        let loaded = load_retained(&file);
        assert_eq!(loaded.get("home/fan").map(|v| v.payload.as_slice()), Some(b"off" as &[u8]));
        assert!(!loaded.contains_key("home/light"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn connect_with_will(client_id: &str, topic: &str, payload: &[u8], qos: u8, retain: bool) -> Vec<u8> {
        let mut body = Vec::new();
        put_string(&mut body, "MQTT");
        let mut flags = 0x02u8 | 0x04 | (qos << 3);
        if retain {
            flags |= 0x20;
        }
        body.extend([4, flags, 0x00, 0x3C]);
        put_string(&mut body, client_id);
        put_string(&mut body, topic);
        body.extend((payload.len() as u16).to_be_bytes());
        body.extend_from_slice(payload);
        packet(0x10, &body)
    }

    #[test]
    fn last_will_is_parsed_and_published_only_on_abnormal_exit() {
        let parsed = parse_connect(&connect_with_will("dev", "devices/a/status", b"offline", 1, true)[2..]).unwrap();
        assert_eq!(parsed.will, Some(Will { topic: "devices/a/status".into(), payload: b"offline".to_vec(), qos: 1, retain: true }));
        assert!(parse_connect(&[0, 4, b'M', b'Q', b'T', b'T', 4, 0x02 | 0x04 | 0x18, 0, 60, 0, 1, b'x', 0, 1, b't', 0, 0]).is_err(), "will QoS 3 is refused");

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("will");
        thread::spawn(move || serve(listener, st, None, None, None));

        let mut watcher = connect(addr, "watcher");
        watcher.write_all(&subscribe_packet(1, "devices/#", 0)).unwrap();
        assert_eq!(read_packet(&mut watcher).unwrap().kind, 9);

        // A device that vanishes: the socket is dropped without DISCONNECT.
        let mut device = TcpStream::connect(addr).unwrap();
        device.write_all(&connect_with_will("dev-a", "devices/a/status", b"offline", 0, false)).unwrap();
        assert_eq!(read_packet(&mut device).unwrap().kind, 2);
        drop(device);
        let gone = read_packet(&mut watcher).unwrap();
        assert!(gone.body.windows(16).any(|w| w == b"devices/a/status"), "will delivered after the drop");
        assert!(gone.body.ends_with(b"offline"));

        // A device that disconnects cleanly: its will is discarded.
        let mut tidy = TcpStream::connect(addr).unwrap();
        tidy.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        tidy.write_all(&connect_with_will("dev-b", "devices/b/status", b"offline", 0, false)).unwrap();
        assert_eq!(read_packet(&mut tidy).unwrap().kind, 2);
        tidy.write_all(&[0xE0, 0x00]).unwrap();
        drop(tidy);

        // Round trip through another client: the next thing the watcher sees is this ping, not dev-b's will.
        let mut pubr = connect(addr, "pinger");
        pubr.write_all(&publish_packet("devices/ping", b"now", 1, 3)).unwrap();
        assert_eq!(read_packet(&mut pubr).unwrap().kind, 4);
        let next = read_packet(&mut watcher).unwrap();
        assert!(next.body.windows(12).any(|w| w == b"devices/ping"), "no will for a clean disconnect");
    }

    #[test]
    fn qos2_is_delivered_exactly_once_in_both_directions() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("qos2");
        thread::spawn(move || serve(listener, st, None, None, None));

        let mut watcher = connect(addr, "watcher");
        watcher.write_all(&subscribe_packet(1, "q2/#", 2)).unwrap();
        assert_eq!(read_packet(&mut watcher).unwrap().body, vec![0, 1, 2], "QoS 2 is granted");

        // Inbound: publish at QoS 2, repeat it before PUBREL (DUP flag), then release.
        let mut pubr = connect(addr, "publisher");
        pubr.write_all(&publish_packet("q2/x", b"once", 2, 5)).unwrap();
        let rec = read_packet(&mut pubr).unwrap();
        assert_eq!((rec.kind, rec.body.clone()), (5, vec![0, 5]), "PUBREC");
        let mut dup = Vec::new();
        put_string(&mut dup, "q2/x");
        dup.extend(5u16.to_be_bytes());
        dup.extend(b"once");
        pubr.write_all(&packet(0x3C, &dup)).unwrap(); // DUP + QoS 2
        assert_eq!(read_packet(&mut pubr).unwrap().kind, 5, "duplicate is acknowledged again");
        pubr.write_all(&packet(0x62, &[0, 5])).unwrap(); // PUBREL
        let comp = read_packet(&mut pubr).unwrap();
        assert_eq!((comp.kind, comp.body.clone()), (7, vec![0, 5]), "PUBCOMP");

        // Outbound: the watcher gets the message once, at QoS 2, and completes the handshake.
        let delivery = read_packet(&mut watcher).unwrap();
        assert_eq!(delivery.flags, 0x04, "QoS 2 delivery");
        let id = u16::from_be_bytes([delivery.body[6], delivery.body[7]]);
        assert!(delivery.body.ends_with(b"once"));
        watcher.write_all(&packet(0x50, &id.to_be_bytes())).unwrap(); // PUBREC
        let release = read_packet(&mut watcher).unwrap();
        assert_eq!((release.kind, release.flags, release.body.clone()), (6, 0x02, id.to_be_bytes().to_vec()), "server sends PUBREL");
        watcher.write_all(&packet(0x70, &id.to_be_bytes())).unwrap(); // PUBCOMP

        // The next thing the watcher sees is a new message, so the duplicate was not delivered.
        let mut pinger = connect(addr, "pinger");
        pinger.write_all(&publish_packet("q2/ping", b"next", 1, 9)).unwrap();
        assert_eq!(read_packet(&mut pinger).unwrap().kind, 4);
        let next = read_packet(&mut watcher).unwrap();
        assert!(next.body.windows(7).any(|w| w == b"q2/ping"), "no duplicate delivery");
    }

    fn open_with_clean(addr: std::net::SocketAddr, client_id: &str, clean: bool) -> (TcpStream, Vec<u8>) {
        let mut body = Vec::new();
        put_string(&mut body, "MQTT");
        body.extend([4, if clean { 0x02 } else { 0x00 }, 0x00, 0x3C]);
        put_string(&mut body, client_id);
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(&packet(0x10, &body)).unwrap();
        let ack = read_packet(&mut s).unwrap();
        assert_eq!(ack.kind, 2);
        (s, ack.body)
    }

    #[test]
    fn persistent_session_keeps_subscriptions_and_queues_messages_while_offline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("sessions");
        thread::spawn(move || serve(listener, st, None, None, None));

        let (mut device, first_ack) = open_with_clean(addr, "sess-a", false);
        assert_eq!(first_ack, vec![0, 0], "no session existed yet");
        device.write_all(&subscribe_packet(1, "dev/#", 1)).unwrap();
        assert_eq!(read_packet(&mut device).unwrap().kind, 9);
        drop(device); // goes offline without DISCONNECT

        // While the device is offline, a QoS 1 message is accepted and kept for it.
        let mut pubr = connect(addr, "sender");
        pubr.write_all(&publish_packet("dev/x", b"while-away", 1, 4)).unwrap();
        assert_eq!(read_packet(&mut pubr).unwrap().kind, 4);

        // Reconnect with the same client id and clean_session = 0: the session is present and the message comes.
        let (mut back, ack) = open_with_clean(addr, "sess-a", false);
        assert_eq!(ack, vec![1, 0], "session present");
        let queued = read_packet(&mut back).unwrap();
        assert_eq!(queued.kind, 3);
        assert_eq!(queued.flags, 0x02, "delivered at QoS 1");
        assert!(queued.body.ends_with(b"while-away"));
        drop(back);

        // A clean-session reconnect starts from nothing.
        let (_clean, clean_ack) = open_with_clean(addr, "sess-a", true);
        assert_eq!(clean_ack, vec![0, 0], "clean session is never present");
    }

    #[test]
    fn a_session_whose_client_stays_away_expires_also_across_a_restart() {
        let dir = std::env::temp_dir().join(format!("macbeth-expiry-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let start = || {
            let st = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap());
            let mut st = st.with_sessions_file(dir.join("data.sessions"));
            st.session_expiry_ms = 1000;
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            thread::spawn(move || serve(listener, Arc::new(st), None, None, None));
            addr
        };
        let present = |addr, id: &str| {
            let (mut client, ack) = open_with_clean(addr, id, false);
            client.write_all(&packet(0xE0, &[])).unwrap(); // DISCONNECT
            ack[0]
        };
        let pause = |ms| thread::sleep(std::time::Duration::from_millis(ms));

        let first = start();
        let (_connected, _) = open_with_clean(first, "stays", false);
        assert_eq!(present(first, "away"), 0);
        pause(100);
        assert_eq!(present(first, "away"), 1);
        pause(1500);
        let saved = std::fs::read_to_string(dir.join("data.sessions")).unwrap();
        assert_eq!(saved.lines().filter(|l| l.starts_with("C ")).count(), 1, "only the connected one is left: {saved}");
        assert_eq!(present(first, "away"), 0);

        // The time away goes on while the server is stopped.
        pause(1200);
        assert_eq!(present(start(), "away"), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn persistent_session_survives_server_restart() {
        let dir = std::env::temp_dir().join(format!("macbeth-sessions-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let file = dir.join("data.sessions");
        let make_state = || {
            let st = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap());
            Arc::new(st.with_sessions_file(file.clone()))
        };

        // First server: the device subscribes, goes offline, and a message is queued for it.
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr1 = first.local_addr().unwrap();
        thread::spawn({
            let st = make_state();
            move || serve(first, st, None, None, None)
        });
        let (mut device, ack) = open_with_clean(addr1, "durable-dev", false);
        assert_eq!(ack, vec![0, 0]);
        device.write_all(&subscribe_packet(1, "dur/#", 1)).unwrap();
        assert_eq!(read_packet(&mut device).unwrap().kind, 9);
        drop(device);
        let mut sender = connect(addr1, "sender");
        sender.write_all(&publish_packet("dur/x", b"kept", 1, 4)).unwrap();
        assert_eq!(read_packet(&mut sender).unwrap().kind, 4);

        // Second server, built from the files alone (a restart): the session and its queued message are back.
        let second = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr2 = second.local_addr().unwrap();
        thread::spawn({
            let st = make_state();
            move || serve(second, st, None, None, None)
        });
        let (mut back, ack2) = open_with_clean(addr2, "durable-dev", false);
        assert_eq!(ack2, vec![1, 0], "session present after the restart");
        let queued = read_packet(&mut back).unwrap();
        assert_eq!(queued.kind, 3);
        assert!(queued.body.ends_with(b"kept"), "queued message delivered after the restart");
        // Acknowledged (PUBACK), otherwise it is rightly sent again at the next connection.
        back.write_all(&packet(0x40, &queued.body[7..9])).unwrap();
        back.write_all(&packet(0xC0, &[])).unwrap();
        assert_eq!(read_packet(&mut back).unwrap().kind, 13);
        drop(back);

        // Its subscription survived too: a new message is delivered to the reconnected session.
        let (back2, ack3) = open_with_clean(addr2, "durable-dev", false);
        assert_eq!(ack3, vec![1, 0]);
        drop(back2); // offline again
        let mut sender2 = connect(addr2, "sender2");
        sender2.write_all(&publish_packet("dur/y", b"again", 1, 5)).unwrap();
        assert_eq!(read_packet(&mut sender2).unwrap().kind, 4);
        let (mut back3, _) = open_with_clean(addr2, "durable-dev", false);
        let again = read_packet(&mut back3).unwrap();
        assert!(again.body.ends_with(b"again"), "the restored subscription receives new messages");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_second_connection_with_the_same_client_id_takes_the_session_over() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("takeover");
        thread::spawn(move || serve(listener, st, None, None, None));

        let (mut old, _) = open_with_clean(addr, "twin", false);
        old.write_all(&subscribe_packet(1, "tk/#", 1)).unwrap();
        assert_eq!(read_packet(&mut old).unwrap().kind, 9);

        // The device reconnects while the server still holds the old connection.
        let (mut new, ack) = open_with_clean(addr, "twin", false);
        assert_eq!(ack, vec![1, 0]);
        assert!(read_packet(&mut old).is_err(), "the old connection is closed by the server");
        thread::sleep(Duration::from_millis(200)); // let the old connection thread finish

        let mut sender = connect(addr, "sender");
        sender.write_all(&publish_packet("tk/1", b"first", 1, 1)).unwrap();
        assert_eq!(read_packet(&mut sender).unwrap().kind, 4);
        sender.write_all(&publish_packet("tk/2", b"second", 1, 2)).unwrap();
        assert_eq!(read_packet(&mut sender).unwrap().kind, 4);

        assert!(read_packet(&mut new).unwrap().body.ends_with(b"first"));
        assert!(read_packet(&mut new).unwrap().body.ends_with(b"second"), "delivered once each, not duplicated");
    }

    /// CONNECT with optional credentials, optional will, and a chosen clean session flag.
    fn connect_full(client_id: &str, clean: bool, credentials: Option<(&str, &str)>, will_topic: Option<&str>) -> Vec<u8> {
        let mut body = Vec::new();
        put_string(&mut body, "MQTT");
        let mut flags = if clean { 0x02u8 } else { 0x00 };
        if will_topic.is_some() {
            flags |= 0x04;
        }
        if credentials.is_some() {
            flags |= 0xC0;
        }
        body.extend([4, flags, 0x00, 0x3C]);
        put_string(&mut body, client_id);
        if let Some(topic) = will_topic {
            put_string(&mut body, topic);
            put_string(&mut body, "will");
        }
        if let Some((user, password)) = credentials {
            put_string(&mut body, user);
            put_string(&mut body, password);
        }
        packet(0x10, &body)
    }

    fn open_full(addr: std::net::SocketAddr, connect_packet: &[u8]) -> (TcpStream, Vec<u8>) {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(connect_packet).unwrap();
        let ack = read_packet(&mut s).unwrap();
        (s, ack.body)
    }

    #[test]
    fn refused_logins_and_denied_topics_never_publish_a_will_and_sessions_belong_to_their_user() {
        let users = load_users(&format!("alice:{}\nbob:{}\n", hash_for("a-pass"), hash_for("b-pass"))).unwrap();
        let acl = Acl::parse("default allow\nrule bob publish secret/x deny\n").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("mirror");
        thread::spawn(move || serve(listener, st, Some(users), None, Some(acl)));

        let (mut watcher, _) = open_full(addr, &connect_full("watcher", true, Some(("alice", "a-pass")), None));
        watcher.write_all(&subscribe_packet(1, "#", 0)).unwrap();
        assert_eq!(read_packet(&mut watcher).unwrap().kind, 9);

        // Wrong password with a will: refused, and the will is not published.
        let (intruder, ack) = open_full(addr, &connect_full("intruder", true, Some(("alice", "nope")), Some("plant/valve")));
        assert_eq!(ack, vec![0, 4]);
        drop(intruder);
        // Accepted client whose will topic its ACL denies: dropped without DISCONNECT, nothing published.
        let (device, _) = open_full(addr, &connect_full("device", true, Some(("bob", "b-pass")), Some("secret/x")));
        drop(device);
        // Empty client id without clean session: identifier rejected.
        let (_, ack) = open_full(addr, &connect_full("", false, Some(("alice", "a-pass")), None));
        assert_eq!(ack, vec![0, 2]);

        thread::sleep(Duration::from_millis(300));
        let (mut pinger, _) = open_full(addr, &connect_full("pinger", true, Some(("alice", "a-pass")), None));
        pinger.write_all(&publish_packet("marker", b"m", 1, 1)).unwrap();
        assert_eq!(read_packet(&mut pinger).unwrap().kind, 4);
        let first = read_packet(&mut watcher).unwrap();
        assert!(first.body.windows(6).any(|w| w == b"marker"), "no will was published before the marker");

        // A session is owned by its user: another user with the same client id starts a new one.
        let (mut mine, _) = open_full(addr, &connect_full("shared-id", false, Some(("alice", "a-pass")), None));
        mine.write_all(&subscribe_packet(1, "alice/#", 1)).unwrap();
        assert_eq!(read_packet(&mut mine).unwrap().kind, 9);
        drop(mine);
        let (_other, ack) = open_full(addr, &connect_full("shared-id", false, Some(("bob", "b-pass")), None));
        assert_eq!(ack, vec![0, 0], "bob does not get alice's session");
    }

    #[test]
    fn a_connection_that_never_sends_connect_is_closed() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("idle");
        thread::spawn(move || serve(listener, st, None, None, None));
        let mut idle = TcpStream::connect(addr).unwrap();
        idle.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let mut byte = [0u8; 1];
        assert_eq!(idle.read(&mut byte).expect("the server closes the connection"), 0);
    }

    #[test]
    fn a_subscriber_that_stops_reading_does_not_block_publishers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("slow");
        thread::spawn(move || serve(listener, st, None, None, None));
        let mut slow = connect(addr, "slow");
        slow.write_all(&subscribe_packet(1, "load/#", 0)).unwrap();
        assert_eq!(read_packet(&mut slow).unwrap().kind, 9);

        let mut sender = connect(addr, "sender");
        let payload = vec![b'x'; 32 * 1024];
        for i in 0..1500u16 {
            sender.write_all(&publish_packet("load/a", &payload, 1, i + 1)).unwrap();
            assert_eq!(read_packet(&mut sender).expect("publisher keeps being acknowledged").kind, 4);
        }
        drop(slow);
    }

    #[test]
    fn a_client_silent_past_its_keep_alive_is_dropped_and_its_will_published() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("keepalive");
        thread::spawn(move || serve(listener, st, None, None, None));
        let mut watcher = connect(addr, "watcher");
        watcher.write_all(&subscribe_packet(1, "ka/#", 0)).unwrap();
        assert_eq!(read_packet(&mut watcher).unwrap().kind, 9);

        // Keep alive 1 second, then nothing: the socket stays open but the client says no more.
        let mut body = Vec::new();
        put_string(&mut body, "MQTT");
        body.extend([4, 0x02 | 0x04, 0x00, 0x01]);
        put_string(&mut body, "silent");
        put_string(&mut body, "ka/silent");
        put_string(&mut body, "gone");
        let mut device = TcpStream::connect(addr).unwrap();
        device.write_all(&packet(0x10, &body)).unwrap();
        assert_eq!(read_packet(&mut device).unwrap().kind, 2);

        let will = read_packet(&mut watcher).expect("will published once the keep alive expires");
        assert!(will.body.ends_with(b"gone"));
        drop(device);
    }

    /// The same scenario as `An_unacknowledged_message_is_sent_again_with_the_duplicate_flag` of the .NET broker.
    #[test]
    fn an_unacknowledged_message_is_sent_again_with_the_duplicate_flag() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("redeliver");
        thread::spawn(move || serve(listener, st, None, None, None));
        let persistent_connect = || {
            let mut body = Vec::new();
            put_string(&mut body, "MQTT");
            body.extend([4, 0x00, 0, 60]);
            put_string(&mut body, "raw");
            let mut c = TcpStream::connect(addr).unwrap();
            c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            c.write_all(&packet(0x10, &body)).unwrap();
            let ack = read_packet(&mut c).unwrap();
            (c, ack)
        };
        let (mut first, _) = persistent_connect();
        first.write_all(&subscribe_packet(1, "t", 1)).unwrap();
        assert_eq!(read_packet(&mut first).unwrap().kind, 9);
        let mut sender = connect(addr, "sender");
        let mut body = Vec::new();
        put_string(&mut body, "t");
        body.extend(7u16.to_be_bytes());
        body.extend(b"x");
        sender.write_all(&packet(0x32, &body)).unwrap();
        let original = read_packet(&mut first).unwrap();
        assert_eq!((original.kind, original.flags), (3, 0x02));
        drop(first); // gone without PUBACK

        thread::sleep(Duration::from_millis(300));
        let (mut back, ack) = persistent_connect();
        assert_eq!(ack.body, vec![1, 0], "session present");
        let again = read_packet(&mut back).expect("redelivery");
        assert_eq!((again.kind, again.flags), (3, 0x0A), "PUBLISH QoS 1 with DUP");
        assert_eq!(again.body, original.body);
        // Acknowledged: nothing is left for the next connection.
        back.write_all(&packet(0x40, &again.body[3..5])).unwrap();
        back.write_all(&packet(0xC0, &[])).unwrap();
        assert_eq!(read_packet(&mut back).unwrap().kind, 13);
        drop(back);
        thread::sleep(Duration::from_millis(300));
        let (mut last, _) = persistent_connect();
        last.write_all(&packet(0xC0, &[])).unwrap();
        assert_eq!(read_packet(&mut last).unwrap().kind, 13, "no redelivery after PUBACK");
    }

    #[test]
    fn messages_in_flight_are_read_back_from_the_sessions_file() {
        let path = std::env::temp_dir().join(format!("macbeth-inflight-{}", std::process::id()));
        let b = |s: &str| crate::b64_encode(s.as_bytes());
        let client = b("c");
        let file = format!(
            "C {client}\nU \nF {client} 1 1 {t} {one}\nF {client} 2 2 {t} {two}\nF {client} 3 1 {t} {three}\nR {client} 2\nD {client} 1\n",
            t = b("t"),
            one = b("one"),
            two = b("two"),
            three = b("three"),
        );
        std::fs::write(&path, file).unwrap();
        let sessions = load_sessions(&path);
        let left: Vec<(u16, u8, bool)> = sessions["c"].inflight.iter().map(|f| (f.id, f.message.qos, f.released)).collect();
        assert_eq!(left, vec![(2, 2, true), (3, 1, false)]);
        let again = encode_sessions(&sessions);
        std::fs::write(&path, again).unwrap();
        assert_eq!(load_sessions(&path)["c"].inflight.len(), 2);
    }

    #[test]
    fn a_line_protocol_publish_reaches_mqtt_subscribers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let st = state("line-notify");
        let server_state = Arc::clone(&st);
        thread::spawn(move || serve(listener, server_state, None, None, None));
        let mut watcher = connect(addr, "watcher");
        watcher.write_all(&subscribe_packet(1, "news/#", 0)).unwrap();
        assert_eq!(read_packet(&mut watcher).unwrap().kind, 9);
        st.notify("news/x", b"hello", 2);
        let got = read_packet(&mut watcher).unwrap();
        assert_eq!(got.kind, 3);
        assert!(got.body.ends_with(b"hello"));
    }

    #[test]
    fn the_number_of_kept_sessions_is_limited() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let dir = std::env::temp_dir().join(format!("macbeth-session-limit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut st = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap());
        st.max_sessions = 1;
        thread::spawn(move || serve(listener, Arc::new(st), None, None, None));
        let (first, _) = open_with_clean(addr, "kept", false);
        drop(first);
        thread::sleep(Duration::from_millis(200));
        for _ in 0..2 {
            let (extra, ack) = open_with_clean(addr, "over-the-limit", false);
            assert_eq!(ack, vec![0, 0], "not kept");
            drop(extra);
            thread::sleep(Duration::from_millis(200));
        }
        assert_eq!(open_with_clean(addr, "kept", false).1, vec![1, 0]);
    }
}
