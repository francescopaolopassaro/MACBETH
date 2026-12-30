//! MQTT 3.1.1 broker for the Rust server (QoS 0 and 1). Every publish is also appended to the durable log.
//! Supported: CONNECT, PUBLISH (QoS 0, 1), PUBACK, SUBSCRIBE and UNSUBSCRIBE with wildcards, PINGREQ, DISCONNECT.
//! Authentication: when a users file is configured, CONNECT must carry a username and a password that match a
//! `pbkdf2-sha256` hash in it (the same format as the .NET `PasswordHasher`). Without a users file, anonymous
//! clients are accepted, as before.
//! Not yet: QoS 2, retained messages, last will delivery, session persistence, topic ACLs.

use crate::admin::Kept;
use crate::mqtt_tls::{Link, LinkReader};
use crate::State;
use rustls::ServerConfig;
use macbeth_core::acl::{Acl, Action};
use macbeth_core::{is_valid_filter, is_valid_topic_name, matches, Envelope};
use std::collections::HashMap;
use std::io::{self, BufReader, Read, Write};
use std::sync::atomic::AtomicUsize;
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

const MAX_PACKET: usize = 256 * 1024;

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
        return Err(invalid("packet too large"));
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
}

pub fn parse_connect(body: &[u8]) -> io::Result<Connect> {
    let mut c = Cursor::new(body);
    if c.string()? != "MQTT" {
        return Err(invalid("protocol name must be MQTT"));
    }
    if c.u8()? != 4 {
        return Err(invalid("only MQTT 3.1.1 (level 4) is supported"));
    }
    let flags = c.u8()?;
    if flags & 0x01 != 0 {
        return Err(invalid("reserved connect flag set"));
    }
    let keep_alive = c.u16()?;
    let client_id = c.string()?;
    let will = if flags & 0x04 != 0 {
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
    Ok(Connect { client_id, keep_alive, username, password, will, clean_session: flags & 0x02 != 0 })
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
    outbound: SyncSender<Vec<u8>>,
    packet_ids: AtomicU64,
    /// Last will still pending. Cleared by DISCONNECT.
    will: Mutex<Option<Will>>,
    /// QoS 2 packet ids received but not yet released by PUBREL: a repeat with the same id is not delivered again.
    inbound_qos2: Mutex<std::collections::HashSet<u16>>,
    /// CONNECT clean session flag. A persistent session (false) outlives the connection.
    clean_session: bool,
    /// Used to close this connection when another one takes over its client id.
    socket: TcpStream,
}

impl Conn {
    /// Queues a delivery from another thread without waiting. A full queue means a slow consumer: it is disconnected.
    fn offer(&self, bytes: Vec<u8>) {
        if let Err(TrySendError::Full(_)) = self.outbound.try_send(bytes) {
            let _ = self.socket.shutdown(std::net::Shutdown::Both);
        }
    }

    /// Queues a reply from this connection's own thread: waits for room (bounded by the write timeout).
    fn send(&self, bytes: &[u8]) -> io::Result<()> {
        self.outbound.send(bytes.to_vec()).map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "connection is closed"))
    }

    fn next_packet_id(&self) -> u16 {
        ((self.packet_ids.fetch_add(1, Ordering::Relaxed) % 65_535) + 1) as u16
    }
}

struct Subscription {
    conn: Arc<Conn>,
    filter: String,
    qos: u8,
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
}

/// Per client id, for clean_session = 0: subscriptions kept across connections, and messages (QoS 1 and 2)
/// waiting for the client while it is offline. The queue is bounded: the oldest message is dropped first.
#[derive(Default)]
struct Session {
    /// User that created the session: another user with the same client id starts a new one.
    user: String,
    subs: Vec<(String, u8)>,
    pending: std::collections::VecDeque<(String, Vec<u8>, u8)>,
    online: bool,
    /// When the client went away, in Unix milliseconds; 0 while it is connected.
    offline_since: u64,
    /// Sent with QoS 1 or 2 and not acknowledged yet: sent again at the next connection (MQTT 3.1.1, 4.4).
    inflight: Vec<InFlight>,
}

#[derive(Clone)]
struct InFlight {
    id: u16,
    qos: u8,
    /// PUBREC received: only PUBREL is left to do.
    released: bool,
    topic: String,
    payload: Vec<u8>,
}

impl InFlight {
    fn packet(&self, duplicate: bool) -> Vec<u8> {
        if self.released {
            return packet((PUBREL << 4) | 0x02, &self.id.to_be_bytes());
        }
        let mut body = Vec::new();
        put_string(&mut body, &self.topic);
        body.extend(self.id.to_be_bytes());
        body.extend_from_slice(&self.payload);
        packet(0x30 | (self.qos << 1) | if duplicate { 0x08 } else { 0 }, &body)
    }

    fn line(&self, client: &str) -> String {
        format!(
            "F {} {} {} {} {}\n{}",
            crate::b64_encode(client.as_bytes()),
            self.id,
            self.qos,
            crate::b64_encode(self.topic.as_bytes()),
            crate::b64_encode(&self.payload),
            if self.released { format!("R {} {}\n", crate::b64_encode(client.as_bytes()), self.id) } else { String::new() }
        )
    }
}

impl Session {
    /// Records a message about to be sent, with a packet id not used by another one in flight.
    fn track(&mut self, conn: &Conn, topic: &str, payload: &[u8], qos: u8) -> InFlight {
        let mut id = conn.next_packet_id();
        while self.inflight.iter().any(|f| f.id == id) {
            id = conn.next_packet_id();
        }
        if self.inflight.len() >= MAX_PENDING_PER_SESSION {
            self.inflight.remove(0);
        }
        let message = InFlight { id, qos, released: false, topic: topic.to_string(), payload: payload.to_vec() };
        self.inflight.push(message.clone());
        message
    }
}

const MAX_PENDING_PER_SESSION: usize = 1000;

/// Sends one message to one connection, with a packet id when the QoS is above 0.
fn deliver(conn: &Conn, topic: &str, payload: &[u8], granted: u8) {
    let mut body = Vec::new();
    put_string(&mut body, topic);
    let first = if granted == 0 {
        0x30
    } else {
        body.extend(conn.next_packet_id().to_be_bytes());
        0x30 | (granted << 1)
    };
    body.extend_from_slice(payload);
    // A client that has gone away must not stop the others.
    conn.offer(packet(first, &body));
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
        if name.is_empty() || !hash.starts_with("pbkdf2-sha256$") {
            return Err(invalid(&format!("users file line {}: hash must be pbkdf2-sha256", n + 1)));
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
            appended: AtomicU64::new(0),
            state,
        }
    }

    /// Publishes the last will of a connection that ended without DISCONNECT. The will is taken once.
    fn publish_will(&self, conn: &Conn) {
        let Some(will) = conn.will.lock().unwrap().take() else { return };
        if !self.state.acl.read().unwrap().is_allowed(&conn.user, Action::Publish, &will.topic) {
            return;
        }
        if self.publish(&will.topic, &will.payload, will.qos).is_ok() && will.retain {
            let _ = self.state.set_retained(&will.topic, &will.payload, None);
        }
    }

    /// True when the CONNECT credentials are accepted.
    fn authenticate(&self, connect: &Connect) -> bool {
        let Some(users) = &self.users else { return true };
        match (&connect.username, &connect.password, users.get(connect.username.as_deref().unwrap_or(""))) {
            (Some(_), Some(password), Some(stored)) => macbeth_core::password::verify(password, stored),
            _ => false,
        }
    }

    fn publish(&self, topic: &str, payload: &[u8], qos: u8) -> io::Result<()> {
        let ts = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0);
        let envelope = Envelope::new(topic, payload.to_vec(), ts);
        // In a cluster the leader replicates it, and every node delivers it when it is committed. A follower
        // refuses, which closes the connection: MQTT 3.1.1 has no way to redirect.
        if let Some(cluster) = self.state.cluster.get() {
            return cluster.publish(&envelope, qos).map(|_| ()).map_err(|e| io::Error::other(e.reply()));
        }
        // Durable first: a publish is acknowledged only once it is in the log.
        self.state.append(&envelope)?;
        self.state.feed(&envelope)?;
        self.fan_out(topic, payload, qos)
    }

    /// Delivers a message that is already in the log.
    fn fan_out(&self, topic: &str, payload: &[u8], qos: u8) -> io::Result<()> {

        // One delivery per client, at the highest QoS among its matching subscriptions.
        let mut targets: HashMap<String, (Arc<Conn>, u8)> = HashMap::new();
        for s in self.subs.lock().unwrap().iter() {
            if matches(&s.filter, topic) {
                let granted = qos.min(s.qos);
                targets
                    .entry(s.conn.id.clone())
                    .and_modify(|(_, q)| *q = (*q).max(granted))
                    .or_insert((Arc::clone(&s.conn), granted));
            }
        }
        for (conn, granted) in targets.values() {
            if *granted > 0 && !conn.clean_session {
                // Recorded before it is sent, so that it is sent again if no acknowledgement comes.
                let mut sessions = self.sessions.lock().unwrap();
                if let Some(session) = sessions.get_mut(&conn.id) {
                    let message = session.track(conn, topic, payload, *granted);
                    self.append_session_lines(&sessions, &message.line(&conn.id), true)?;
                    conn.offer(message.packet(false));
                    continue;
                }
            }
            deliver(conn, topic, payload, *granted);
        }

        // Offline persistent sessions keep QoS 1 and 2 messages for their next connection.
        let mut sessions = self.sessions.lock().unwrap();
        let mut changed = false;
        for (_, session) in sessions.iter_mut().filter(|(client, s)| !s.online && !targets.contains_key(*client)) {
            let matched = session.subs.iter().filter(|(f, _)| matches(f, topic)).map(|(_, q)| qos.min(*q)).max();
            if let Some(granted) = matched.filter(|g| *g > 0) {
                if session.pending.len() >= MAX_PENDING_PER_SESSION {
                    session.pending.pop_front();
                }
                session.pending.push_back((topic.to_string(), payload.to_vec(), granted));
                changed = true;
            }
        }
        if changed {
            self.save_sessions(&sessions)?;
        }
        Ok(())
    }

    /// Attaches a connection to its persistent session. Returns whether the session already existed, and the
    /// packets to send after CONNACK: what was not acknowledged, then what was queued while offline.
    fn open_session(&self, conn: &Arc<Conn>) -> (bool, Vec<Vec<u8>>) {
        let mut live = self.live.lock().unwrap();
        let mut subs = self.subs.lock().unwrap();
        // Session takeover: the server closes the older connection of the same client id (MQTT 3.1.1, 3.1.4).
        if let Some(old) = live.insert(conn.id.clone(), Arc::clone(conn)) {
            subs.retain(|s| !Arc::ptr_eq(&s.conn, &old));
            let _ = old.socket.shutdown(std::net::Shutdown::Both);
        }
        self.state.mqtt_connected.store(live.len(), Ordering::Relaxed);
        self.expire_sessions();
        let mut sessions = self.sessions.lock().unwrap();
        if conn.clean_session {
            if sessions.remove(&conn.id).is_some() {
                self.save_sessions_quietly(&sessions);
            }
            return (false, Vec::new());
        }
        if sessions.get(&conn.id).is_some_and(|s| s.user != conn.user) {
            sessions.remove(&conn.id);
        }
        let present = sessions.contains_key(&conn.id);
        if !present && sessions.len() >= self.state.max_sessions {
            return (false, Vec::new()); // served like a clean session: nothing is kept
        }
        let session = sessions.entry(conn.id.clone()).or_default();
        session.user = conn.user.clone();
        session.online = true;
        session.offline_since = 0;
        for (filter, qos) in &session.subs {
            subs.push(Subscription { conn: Arc::clone(conn), filter: filter.clone(), qos: *qos });
        }
        // New ids must not collide with those in flight.
        let highest = session.inflight.iter().map(|f| u64::from(f.id)).max().unwrap_or(0);
        conn.packet_ids.store(highest, Ordering::Relaxed);
        let mut send: Vec<Vec<u8>> = session.inflight.iter().map(|f| f.packet(true)).collect();
        let queued = std::mem::take(&mut session.pending);
        let changed = !queued.is_empty();
        for (topic, payload, qos) in queued {
            send.push(session.track(conn, &topic, &payload, qos).packet(false));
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
        if conn.clean_session {
            return;
        }
        let mut sessions = self.sessions.lock().unwrap();
        let Some(session) = sessions.get_mut(&conn.id) else { return };
        let Some(i) = session.inflight.iter().position(|f| f.id == id && f.qos == qos) else { return };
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

    /// Ends a connection: clean sessions are forgotten; persistent ones keep their subscriptions and go offline.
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
        let mine: Vec<(String, u8)> = subs.iter().filter(|s| Arc::ptr_eq(&s.conn, conn)).map(|s| (s.filter.clone(), s.qos)).collect();
        subs.retain(|s| !Arc::ptr_eq(&s.conn, conn));
        let mut sessions = self.sessions.lock().unwrap();
        if conn.clean_session {
            if sessions.remove(&conn.id).is_some() {
                self.save_sessions_quietly(&sessions);
            }
        } else if let Some(session) = sessions.get_mut(&conn.id) {
            session.subs = mine;
            session.online = false;
            session.offline_since = crate::now_ms();
            let since = session.offline_since;
            self.note_presence(&sessions, &conn.id, since);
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
        let expiry = self.state.session_expiry_ms;
        if expiry == 0 {
            return;
        }
        let now = crate::now_ms();
        let mut sessions = self.sessions.lock().unwrap();
        let before = sessions.len();
        sessions.retain(|_, s| s.online || now.saturating_sub(s.offline_since) <= expiry);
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

    fn subscribe(&self, conn: &Arc<Conn>, filter: &str, qos: u8) {
        let live = self.live.lock().unwrap();
        if !live.get(&conn.id).is_some_and(|c| Arc::ptr_eq(c, conn)) {
            return;
        }
        let mut subs = self.subs.lock().unwrap();
        subs.retain(|s| !(Arc::ptr_eq(&s.conn, conn) && s.filter == filter));
        subs.push(Subscription { conn: Arc::clone(conn), filter: filter.to_string(), qos });
        if !conn.clean_session {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(session) = sessions.get_mut(&conn.id) {
                session.subs.retain(|(f, _)| f != filter);
                session.subs.push((filter.to_string(), qos));
                self.save_sessions_quietly(&sessions);
            }
        }
    }

    fn unsubscribe(&self, conn: &Arc<Conn>, filter: &str) {
        let live = self.live.lock().unwrap();
        if !live.get(&conn.id).is_some_and(|c| Arc::ptr_eq(c, conn)) {
            return;
        }
        self.subs.lock().unwrap().retain(|s| !(Arc::ptr_eq(&s.conn, conn) && s.filter == filter));
        if !conn.clean_session {
            let mut sessions = self.sessions.lock().unwrap();
            if let Some(session) = sessions.get_mut(&conn.id) {
                session.subs.retain(|(f, _)| f != filter);
                self.save_sessions_quietly(&sessions);
            }
        }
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

/// Handles one packet. Returns Ok(false) when the client asked to disconnect.
fn handle(broker: &Broker, conn: &Arc<Conn>, p: Packet) -> io::Result<bool> {
    match p.kind {
        PUBLISH => {
            let qos = (p.flags >> 1) & 0x03;
            if qos == 3 {
                return Err(invalid("PUBLISH QoS 3 is not valid"));
            }
            let mut c = Cursor::new(&p.body);
            let topic = c.string()?;
            let id = if qos > 0 { Some(c.u16()?) } else { None };
            let payload = c.rest().to_vec();
            if !is_valid_topic_name(&topic) {
                return Err(invalid("invalid topic name"));
            }
            // A denied publish is dropped: not delivered and not logged. QoS 1 and 2 are still acknowledged.
            let allowed = broker.state.acl.read().unwrap().is_allowed(&conn.user, Action::Publish, &topic);
            match (qos, id) {
                (2, Some(id)) => {
                    // Exactly once: the first PUBLISH with this id is delivered, a repeat before PUBREL is not.
                    let first_time = conn.inbound_qos2.lock().unwrap().insert(id);
                    if first_time && allowed {
                        broker.publish(&topic, &payload, qos)?;
                        if p.flags & 0x01 != 0 {
                            broker.state.set_retained(&topic, &payload, None)?;
                        }
                    }
                    conn.send(&packet(PUBREC << 4, &id.to_be_bytes()))?;
                }
                _ => {
                    if allowed {
                        broker.publish(&topic, &payload, qos)?;
                        if p.flags & 0x01 != 0 {
                            broker.state.set_retained(&topic, &payload, None)?;
                        }
                    }
                    if let Some(id) = id {
                        conn.send(&packet(0x40, &id.to_be_bytes()))?; // PUBACK
                    }
                }
            }
            Ok(true)
        }
        PUBACK => {
            let id = Cursor::new(&p.body).u16()?;
            broker.acknowledge(conn, id, 1, true);
            Ok(true)
        }
        PUBREC => {
            // Subscriber received our QoS 2 delivery: release it.
            let mut c = Cursor::new(&p.body);
            let id = c.u16()?;
            broker.acknowledge(conn, id, 2, false);
            conn.send(&packet((PUBREL << 4) | 0x02, &id.to_be_bytes()))?;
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
            Ok(true)
        }
        SUBSCRIBE => {
            if p.flags != 0x02 {
                return Err(invalid("SUBSCRIBE flags must be 0x02"));
            }
            let mut c = Cursor::new(&p.body);
            let id = c.u16()?;
            let mut granted = Vec::new();
            let mut replay = Vec::new();
            while !c.at_end() {
                let filter = c.string()?;
                let requested = c.u8()?;
                if is_valid_filter(&filter)
                    && requested <= 2
                    && broker.state.acl.read().unwrap().is_allowed(&conn.user, Action::Subscribe, &filter)
                    && broker.has_room_for(conn, &filter)
                {
                    let qos = requested.min(2);
                    broker.subscribe(conn, &filter, qos);
                    granted.push(qos);
                    replay.push(filter);
                } else {
                    granted.push(0x80);
                }
            }
            if granted.is_empty() {
                return Err(invalid("SUBSCRIBE without topic filters"));
            }
            let mut body = id.to_be_bytes().to_vec();
            body.extend(granted);
            conn.send(&packet(0x90, &body))?; // SUBACK
            // Retained messages go out after the SUBACK, with the retain flag set.
            for filter in &replay {
                for (topic, crate::admin::Kept { payload, .. }) in broker.state.retained_for(&filter) {
                    let mut out = Vec::new();
                    put_string(&mut out, &topic);
                    out.extend(&payload);
                    conn.send(&packet(0x31, &out))?;
                }
            }
            Ok(true)
        }
        UNSUBSCRIBE => {
            if p.flags != 0x02 {
                return Err(invalid("UNSUBSCRIBE flags must be 0x02"));
            }
            let mut c = Cursor::new(&p.body);
            let id = c.u16()?;
            while !c.at_end() {
                let filter = c.string()?;
                broker.unsubscribe(conn, &filter);
            }
            conn.send(&packet(0xB0, &id.to_be_bytes()))?; // UNSUBACK
            Ok(true)
        }
        PINGREQ => {
            conn.send(&[0xD0, 0x00])?;
            Ok(true)
        }
        DISCONNECT => {
            // A clean disconnect discards the last will.
            conn.will.lock().unwrap().take();
            Ok(false)
        }
        CONNECT => Err(invalid("second CONNECT on the same connection")),
        _ => Err(invalid("packet type not supported")),
    }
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
            map.insert(topic.to_string(), Kept { payload, key, at_ms });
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
        Some(k) => format!("{topic}\t{}\t{}\t{}\n", crate::b64_encode(&k.payload), k.at_ms, k.key.as_ref().map_or_else(|| "-".to_string(), |k| crate::b64_encode(k.as_bytes()))),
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
///   `S <qos> <filter>`         a subscription of the session
///   `M <qos> <topic> <payload>` a message waiting for the client (payload may be empty)
///   `F <client> <id> <qos> <topic> <payload>`  sent, not acknowledged
///   `R <client> <id>`          PUBREC received for it
///   `D <client> <id>`          acknowledged
fn encode_sessions(sessions: &HashMap<String, Session>) -> String {
    let mut out = String::new();
    for (client, session) in sessions {
        out.push_str(&format!("C {}\n", crate::b64_encode(client.as_bytes())));
        out.push_str(&format!("U {}\n", crate::b64_encode(session.user.as_bytes())));
        out.push_str(&format!("O {} {}\n", crate::b64_encode(client.as_bytes()), session.offline_since));
        for (filter, qos) in &session.subs {
            out.push_str(&format!("S {qos} {}\n", crate::b64_encode(filter.as_bytes())));
        }
        for (topic, payload, qos) in &session.pending {
            out.push_str(&format!("M {qos} {} {}\n", crate::b64_encode(topic.as_bytes()), crate::b64_encode(payload)));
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
        let fields: Vec<&str> = line.split(' ').collect();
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
            ["S", qos, filter] => {
                if let (Some(client), Ok(qos), Some(filter)) = (&current, qos.parse::<u8>(), text_of(filter)) {
                    sessions.get_mut(client).unwrap().subs.push((filter, qos));
                }
            }
            ["M", qos, topic, payload] => {
                if let (Some(client), Ok(qos), Some(topic), Some(payload)) = (&current, qos.parse::<u8>(), text_of(topic), crate::b64_decode(payload)) {
                    sessions.get_mut(client).unwrap().pending.push_back((topic, payload, qos));
                }
            }
            ["F", client, id, qos, topic, payload] => {
                if let (Some(client), Ok(id), Ok(qos), Some(topic), Some(payload)) =
                    (text_of(client), id.parse(), qos.parse(), text_of(topic), crate::b64_decode(payload))
                {
                    if let Some(session) = sessions.get_mut(&client) {
                        session.inflight.push(InFlight { id, qos, released: false, topic, payload });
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
    let Ok(connect) = parse_connect(&first.body) else { return };
    if !broker.authenticate(&connect) {
        // CONNACK with return code 4: bad user name or password. Then the connection closes.
        let _ = out.write(&[0x20, 0x02, 0x00, 0x04]);
        return;
    }
    if connect.client_id.is_empty() && !connect.clean_session {
        // A persistent session needs a client id: return code 2, identifier rejected.
        let _ = out.write(&[0x20, 0x02, 0x00, 0x02]);
        return;
    }
    let Ok(socket) = control.try_clone() else { return };
    let id = if connect.client_id.is_empty() { broker.next_anonymous_id() } else { connect.client_id.clone() };
    let keep_alive = connect.keep_alive;
    let user = connect.username.clone().unwrap_or_default();
    let writer_socket = control;
    let (outbound, queued) = sync_channel::<Vec<u8>>(OUTBOUND_CAPACITY);
    thread::spawn(move || {
        for bytes in queued {
            if out.write(&bytes).is_err() {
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
        will: Mutex::new(connect.will.clone()),
        inbound_qos2: Mutex::new(std::collections::HashSet::new()),
        clean_session: connect.clean_session,
        socket,
    });

    // Keep-alive: the client must send something within 1.5 times the interval.
    let idle_limit = (keep_alive > 0).then(|| Duration::from_millis(keep_alive as u64 * 1500));
    reader.get_ref().set_timeout(idle_limit);
    let (session_present, to_send) = broker.open_session(&conn);
    if conn.send(&[0x20, 0x02, session_present as u8, 0x00]).is_err() {
        broker.close_session(&conn);
        return;
    }
    for bytes in to_send {
        if conn.send(&bytes).is_err() {
            break;
        }
    }
    loop {
        let Ok(p) = read_packet(&mut reader) else { break };
        match handle(&broker, &conn, p) {
            Ok(true) => {}
            _ => break,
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
    broker.state.on_publish(move |topic, payload, qos| {
        if let Some(broker) = weak.upgrade() {
            if let Err(e) = broker.fan_out(topic, payload, qos) {
                eprintln!("could not deliver to MQTT subscribers: {e}");
            }
        }
    });
    let expiry = broker.state.session_expiry_ms;
    if expiry > 0 {
        let weak = Arc::downgrade(&broker);
        let pause = std::time::Duration::from_millis((expiry / 4).clamp(100, 60_000));
        thread::spawn(move || {
            while let Some(broker) = weak.upgrade() {
                broker.expire_sessions();
                drop(broker);
                thread::sleep(pause);
            }
        });
    }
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
        let left: Vec<(u16, u8, bool)> = sessions["c"].inflight.iter().map(|f| (f.id, f.qos, f.released)).collect();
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
