//! Rust client for the MACBETH server line protocol (PING, PUB, READ, QCREATE, QPUB, QDEQ, QACK, QNACK, QSTATS, QREPLAY).
//! Standard library only, plus `macbeth-core` for retry and overflow.

use macbeth_core::queue::{Lease, Message};
use macbeth_core::resilience::retry;
use macbeth_core::spill::SpillingPublisher;
use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;
use std::time::Duration;

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

mod http;
pub use http::{http_request, json_quote, json_strings};

pub fn b64_encode(data: &[u8]) -> String {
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

pub fn b64_decode(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf: u32 = 0;
    let mut bits = 0;
    for c in text.bytes() {
        if c == b'=' {
            break;
        }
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

#[derive(Debug)]
pub enum ClientError {
    Io(io::Error),
    /// The server answered with an error line or an unexpected reply.
    Server(String),
}

impl From<io::Error> for ClientError {
    fn from(e: io::Error) -> Self {
        ClientError::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, ClientError>;

#[derive(Debug, PartialEq, Eq)]
pub struct QueueStats {
    pub ready: usize,
    pub delayed: usize,
    pub leased: usize,
    pub dead: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionPublished {
    pub partition: u32,
    pub offset: i64,
    pub duplicate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupAssignment {
    pub generation: u64,
    pub partitions: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionRecord {
    pub partition: u32,
    pub offset: i64,
    pub timestamp_ms: i64,
    pub key: Option<String>,
    pub payload: Vec<u8>,
}

/// What a transaction stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionOutcome {
    pub duplicate: bool,
    /// Offsets in the main log.
    pub offsets: Vec<i64>,
    /// (partition, offset) of the messages of partitioned topics.
    pub partitioned: Vec<(u32, i64)>,
}

/// Messages and group offsets applied together or not at all; send it with `Client::commit_transaction`.
#[derive(Debug, Default, Clone)]
pub struct Transaction {
    lines: Vec<String>,
}

impl Transaction {
    pub fn publish(&mut self, topic: &str, payload: &[u8]) -> &mut Self {
        self.lines.push(format!("TPUB {topic} {}", b64_encode(payload)));
        self
    }

    pub fn publish_to_topic(&mut self, topic: &str, key: Option<&str>, payload: &[u8]) -> &mut Self {
        let key = key.map_or_else(|| "-".to_string(), |k| b64_encode(k.as_bytes()));
        self.lines.push(format!("TPPUB {topic} {key} {}", b64_encode(payload)));
        self
    }

    pub fn commit_offset(&mut self, topic: &str, group: &str, member: &str, generation: u64, partition: u32, next: i64) -> &mut Self {
        self.lines.push(format!("TOFFSET {topic} {group} {member} {generation} {partition} {next}"));
        self
    }
}

/// A connection, plain or TLS.
trait Transport: io::Read + Write + Send {}
impl<T: io::Read + Write + Send> Transport for T {}

#[cfg(feature = "tls")]
fn invalid_input(error: impl std::fmt::Display) -> ClientError {
    ClientError::Io(io::Error::new(io::ErrorKind::InvalidInput, error.to_string()))
}

/// TLS settings (feature `tls`): the authority that signed the server certificate, in PEM, and for a server started
/// with `--client-ca` the client certificate and key, in PEM.
#[cfg(feature = "tls")]
pub fn tls_config(ca_pem: &[u8], client: Option<(&[u8], &[u8])>) -> Result<std::sync::Arc<rustls::ClientConfig>> {
    use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
    let mut roots = rustls::RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(ca_pem) {
        roots.add(certificate.map_err(invalid_input)?).map_err(invalid_input)?;
    }
    #[allow(deprecated)] // same provider as the server
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(invalid_input)?
        .with_root_certificates(roots);
    let config = match client {
        None => builder.with_no_client_auth(),
        Some((certificate, key)) => {
            let chain = CertificateDer::pem_slice_iter(certificate).collect::<std::result::Result<Vec<_>, _>>().map_err(invalid_input)?;
            let key = PrivateKeyDer::from_pem_slice(key).map_err(invalid_input)?;
            builder.with_client_auth_cert(chain, key).map_err(invalid_input)?
        }
    };
    Ok(std::sync::Arc::new(config))
}

/// The options of a queue, for either server. `reject_when_full` needs a `max_length`.
#[derive(Debug, Clone)]
pub struct QueueSettings {
    pub max_deliveries: u32,
    pub lease_ms: u64,
    pub max_length: Option<usize>,
    pub reject_when_full: bool,
    pub ttl_ms: Option<u64>,
    pub dead_letter_topic: Option<String>,
}

impl Default for QueueSettings {
    fn default() -> Self {
        Self { max_deliveries: 5, lease_ms: 30_000, max_length: None, reject_when_full: false, ttl_ms: None, dead_letter_topic: None }
    }
}

impl QueueSettings {
    fn command(&self, command: &str, queue: &str) -> Result<String> {
        let mut line = format!("{command} {queue} {} {}", self.max_deliveries, self.lease_ms);
        if let Some(topic) = &self.dead_letter_topic {
            line.push_str(&format!(" {}", word(topic)?));
        }
        if let Some(ttl) = self.ttl_ms {
            line.push_str(&format!(" ttl={ttl}"));
        }
        if let Some(max) = self.max_length {
            line.push_str(&format!(" max={max}"));
        }
        if self.reject_when_full {
            line.push_str(" overflow=reject");
        }
        Ok(line)
    }
}

/// One word of a command.
fn word(text: &str) -> Result<&str> {
    if text.is_empty() || text.contains(char::is_whitespace) {
        return Err(ClientError::Server("a lock name, tenant or owner is one word".to_string()));
    }
    Ok(text)
}

/// One connection to the server. Requests are sequential on a connection.
pub struct Client {
    io: BufReader<Box<dyn Transport>>,
}

impl Client {
    pub fn connect(addr: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        Ok(Self { io: BufReader::new(Box::new(stream)) })
    }

    /// Connects with TLS (feature `tls`). `server_name` is checked against the server certificate; build `config`
    /// with [`tls_config`]. A server started with `--token-file` also needs the token.
    #[cfg(feature = "tls")]
    pub fn connect_tls(addr: &str, server_name: &str, config: std::sync::Arc<rustls::ClientConfig>, token: Option<&str>) -> Result<Self> {
        let tcp = TcpStream::connect(addr)?;
        tcp.set_nodelay(true)?;
        let name = rustls::pki_types::ServerName::try_from(server_name.to_string()).map_err(invalid_input)?;
        let session = rustls::ClientConnection::new(config, name).map_err(invalid_input)?;
        let mut client = Self { io: BufReader::new(Box::new(rustls::StreamOwned::new(session, tcp))) };
        if let Some(token) = token {
            client.authenticate(token)?;
        }
        Ok(client)
    }

    fn authenticate(&mut self, token: &str) -> Result<()> {
        let reply = self.send(&format!("AUTH {token}"))?;
        if reply != "OK" {
            return Err(ClientError::Io(io::Error::new(io::ErrorKind::PermissionDenied, "the server refused the token")));
        }
        Ok(())
    }

    /// Logs in as a user of the line protocol (`--line-users`): what the user may do is what the ACL allows. It is
    /// the first thing to send on a connection, in place of the token.
    pub fn login(&mut self, user: &str, password: &str) -> Result<()> {
        if user.contains(char::is_whitespace) || password.contains(['\r', '\n']) {
            return Err(ClientError::Server("a user name is one word and a password one line".to_string()));
        }
        if self.send(&format!("LOGIN {user} {password}"))? != "OK" {
            return Err(ClientError::Io(io::Error::new(io::ErrorKind::PermissionDenied, "the server refused the user or the password")));
        }
        Ok(())
    }

    /// Connects to a server that requires a token (`--token-file` or `MACBETH_TOKEN`).
    pub fn connect_with_token(addr: &str, token: &str) -> Result<Self> {
        let mut client = Self::connect(addr)?;
        client.authenticate(token)?;
        Ok(client)
    }

    /// Applies a transaction. With a producer (id, sequence), a retry is not applied twice.
    pub fn commit_transaction(&mut self, transaction: &Transaction, producer: Option<(&str, u64)>) -> Result<TransactionOutcome> {
        // A newline inside a name would add a command of its own.
        if transaction.lines.iter().any(|l| l.contains(['\n', '\r'])) {
            return Err(ClientError::Server("names must not contain line breaks".to_string()));
        }
        let mut reply = self.send("TBEGIN")?;
        for line in &transaction.lines {
            if reply != "OK" {
                break;
            }
            reply = self.send(line)?;
        }
        if reply != "OK" {
            self.send("TABORT")?;
            return Err(ClientError::Server(reply));
        }
        let suffix = producer.map_or_else(String::new, |(id, sequence)| format!(" {id} {sequence}"));
        let reply = self.send(&format!("TCOMMIT{suffix}"))?;
        if reply == "DUP" {
            return Ok(TransactionOutcome { duplicate: true, offsets: Vec::new(), partitioned: Vec::new() });
        }
        let bad = || ClientError::Server(reply.clone());
        let ["OK", offsets, partitioned] = reply.split(' ').collect::<Vec<_>>()[..] else { return Err(bad()) };
        let offsets = offsets.split(',').filter(|s| *s != "-").map(|s| s.parse().map_err(|_| bad())).collect::<Result<_>>()?;
        let partitioned = partitioned
            .split(',')
            .filter(|s| *s != "-")
            .map(|s| s.split_once(':').and_then(|(p, o)| Some((p.parse().ok()?, o.parse().ok()?))).ok_or_else(bad))
            .collect::<Result<_>>()?;
        Ok(TransactionOutcome { duplicate: false, offsets, partitioned })
    }

    fn send(&mut self, line: &str) -> Result<String> {
        writeln!(self.io.get_mut(), "{line}")?;
        self.io.get_mut().flush()?;
        let mut reply = String::new();
        if self.io.read_line(&mut reply)? == 0 {
            return Err(ClientError::Io(io::Error::new(io::ErrorKind::UnexpectedEof, "server closed the connection")));
        }
        Ok(reply.trim_end().to_string())
    }

    /// Sends one line of the protocol and returns the reply lines, without the closing `END` of a list.
    /// An `ERR` reply is an error.
    pub fn command(&mut self, line: &str) -> Result<Vec<String>> {
        if line.contains(['\n', '\r']) {
            return Err(ClientError::Server("a command is one line".to_string()));
        }
        let mut words = line.split_whitespace();
        let command = words.next().unwrap_or("").to_ascii_uppercase();
        let list = matches!(command.as_str(), "READ" | "QDEQ" | "GREAD" | "GROUPS" | "PPOLL")
            || (command == "PRESENCE" && words.next().is_some_and(|w| w.eq_ignore_ascii_case("LIST")));
        let first = self.send(line)?;
        if first.starts_with("ERR") {
            return Err(ClientError::Server(first));
        }
        if !list {
            return Ok(vec![first]);
        }
        if first == "END" {
            return Ok(Vec::new());
        }
        let mut lines = vec![first];
        lines.extend(self.lines_until_end()?);
        Ok(lines)
    }

    fn lines_until_end(&mut self) -> Result<Vec<String>> {
        let mut out = Vec::new();
        loop {
            let mut line = String::new();
            if self.io.read_line(&mut line)? == 0 {
                return Err(ClientError::Io(io::Error::new(io::ErrorKind::UnexpectedEof, "server closed the connection")));
            }
            let line = line.trim_end().to_string();
            if line == "END" {
                return Ok(out);
            }
            if line.starts_with("ERR") {
                return Err(ClientError::Server(line));
            }
            out.push(line);
        }
    }

    fn expect_ok_number(reply: &str) -> Result<u64> {
        reply
            .strip_prefix("OK ")
            .and_then(|n| n.trim().parse().ok())
            .ok_or_else(|| ClientError::Server(reply.to_string()))
    }

    /// Takes a distributed lock, or renews it when `owner` has it. Returns the fencing token, or None when another
    /// has it after `wait` (at most one minute, during which this connection is busy). Names have no spaces.
    pub fn lock(&mut self, tenant: &str, name: &str, owner: &str, ttl: Duration, wait: Duration) -> Result<Option<u64>> {
        let reply = self.send(&format!("LOCK {} {} {} {} {}", word(tenant)?, word(name)?, word(owner)?, ttl.as_millis(), wait.as_millis()))?;
        if reply == "BUSY" {
            return Ok(None);
        }
        Self::expect_ok_number(&reply).map(Some)
    }

    /// False when `owner` does not hold the lock.
    pub fn unlock(&mut self, tenant: &str, name: &str, owner: &str) -> Result<bool> {
        let reply = self.send(&format!("UNLOCK {} {} {}", word(tenant)?, word(name)?, word(owner)?))?;
        match reply.as_str() {
            "OK" => Ok(true),
            "ERR not held" => Ok(false),
            _ => Err(ClientError::Server(reply)),
        }
    }

    /// Creates a partitioned topic, or checks that it exists with the same partition count.
    pub fn partition_create(&mut self, topic: &str, partitions: u32) -> Result<()> {
        self.ok(&format!("PCREATE {topic} {partitions}")).map(drop)
    }

    /// Publishes to a partitioned topic. `producer` is the (id, sequence) of an idempotent producer.
    pub fn partition_publish(&mut self, topic: &str, key: Option<&str>, payload: &[u8], producer: Option<(&str, u64)>) -> Result<PartitionPublished> {
        let key = key.map_or_else(|| "-".to_string(), |k| b64_encode(k.as_bytes()));
        let suffix = producer.map_or_else(String::new, |(id, sequence)| format!(" {id} {sequence}"));
        let reply = self.send(&format!("PPUB {topic} {key} {}{suffix}", b64_encode(payload)))?;
        let words: Vec<&str> = reply.split(' ').collect();
        match words[..] {
            [status @ ("OK" | "DUP"), partition, offset] => match (partition.parse(), offset.parse()) {
                (Ok(partition), Ok(offset)) => Ok(PartitionPublished { partition, offset, duplicate: status == "DUP" }),
                _ => Err(ClientError::Server(reply.clone())),
            },
            _ => Err(ClientError::Server(reply.clone())),
        }
    }

    /// Joins a consumer group (or refreshes the membership) and returns the assigned partitions.
    pub fn group_join(&mut self, topic: &str, group: &str, member: &str, session_ms: u64) -> Result<GroupAssignment> {
        self.assignment(&format!("PJOIN {topic} {group} {member} {session_ms}"))
    }

    /// Keeps the member alive. A changed generation means a rebalance happened.
    pub fn group_heartbeat(&mut self, topic: &str, group: &str, member: &str) -> Result<GroupAssignment> {
        self.assignment(&format!("PBEAT {topic} {group} {member}"))
    }

    pub fn group_leave(&mut self, topic: &str, group: &str, member: &str) -> Result<()> {
        self.ok(&format!("PLEAVE {topic} {group} {member}")).map(drop)
    }

    /// Records of the member's partitions from the committed offsets.
    pub fn group_poll(&mut self, topic: &str, group: &str, member: &str, generation: u64, max: usize) -> Result<Vec<PartitionRecord>> {
        self.group_poll_wait(topic, group, member, generation, max, Duration::ZERO)
    }

    /// Like `group_poll`, but the server waits up to `wait` (at most 30 s) for something to read.
    pub fn group_poll_wait(&mut self, topic: &str, group: &str, member: &str, generation: u64, max: usize, wait: Duration) -> Result<Vec<PartitionRecord>> {
        writeln!(self.io.get_mut(), "PPOLL {topic} {group} {member} {generation} {max} {}", wait.as_millis())?;
        self.io.get_mut().flush()?;
        let mut records = Vec::new();
        loop {
            let mut line = String::new();
            if self.io.read_line(&mut line)? == 0 {
                return Err(ClientError::Io(io::Error::new(io::ErrorKind::UnexpectedEof, "server closed the connection")));
            }
            let line = line.trim_end();
            if line == "END" {
                return Ok(records);
            }
            let words: Vec<&str> = line.split(' ').collect();
            let record = match words[..] {
                ["R", partition, offset, timestamp, key, payload] => (|| {
                    Some(PartitionRecord {
                        partition: partition.parse().ok()?,
                        offset: offset.parse().ok()?,
                        timestamp_ms: timestamp.parse().ok()?,
                        key: if key == "-" { None } else { Some(String::from_utf8(b64_decode(key)?).ok()?) },
                        payload: b64_decode(payload)?,
                    })
                })(),
                _ => None,
            };
            records.push(record.ok_or_else(|| ClientError::Server(line.to_string()))?);
        }
    }

    pub fn group_commit_partition(&mut self, topic: &str, group: &str, member: &str, generation: u64, partition: u32, next: i64) -> Result<()> {
        self.ok(&format!("PCOMMIT {topic} {group} {member} {generation} {partition} {next}")).map(drop)
    }

    /// Declares a `direct`, `topic` or `fanout` exchange.
    pub fn exchange_declare(&mut self, exchange: &str, kind: &str) -> Result<()> {
        self.ok(&format!("XDECLARE {exchange} {kind}")).map(drop)
    }

    pub fn bind(&mut self, exchange: &str, queue: &str, pattern: &str) -> Result<()> {
        self.ok(&format!("XBIND {exchange} {queue} {pattern}")).map(drop)
    }

    pub fn unbind(&mut self, exchange: &str, queue: &str, pattern: &str) -> Result<bool> {
        Ok(self.ok(&format!("XUNBIND {exchange} {queue} {pattern}"))? == "1")
    }

    /// Publishes to an exchange and returns how many queues got the message.
    pub fn exchange_publish(&mut self, exchange: &str, routing_key: &str, payload: &[u8]) -> Result<u32> {
        let reply = self.ok(&format!("XPUB {exchange} {routing_key} {}", b64_encode(payload)))?;
        reply.parse().map_err(|_| ClientError::Server(reply.clone()))
    }

    fn ok(&mut self, line: &str) -> Result<String> {
        let reply = self.send(line)?;
        match reply.strip_prefix("OK") {
            Some(rest) => Ok(rest.trim().to_string()),
            None => Err(ClientError::Server(reply)),
        }
    }

    fn assignment(&mut self, line: &str) -> Result<GroupAssignment> {
        let reply = self.ok(line)?;
        let bad = || ClientError::Server(reply.clone());
        let (generation, list) = reply.split_once(' ').ok_or_else(bad)?;
        let partitions = if list == "-" { Vec::new() } else { list.split(',').map(str::parse).collect::<std::result::Result<_, _>>().map_err(|_| bad())? };
        Ok(GroupAssignment { generation: generation.parse().map_err(|_| bad())?, partitions })
    }

    pub fn ping(&mut self) -> Result<()> {
        match self.send("PING")?.as_str() {
            "PONG" => Ok(()),
            other => Err(ClientError::Server(other.to_string())),
        }
    }

    /// Appends to the log. Returns the offset.
    pub fn publish(&mut self, topic: &str, payload: &[u8]) -> Result<u64> {
        let reply = self.send(&format!("PUB {topic} {}", b64_encode(payload)))?;
        Self::expect_ok_number(&reply)
    }

    /// Reads up to `max` log records from `from`. Each item is (offset, topic, payload).
    pub fn read(&mut self, from: u64, max: usize) -> Result<Vec<(u64, String, Vec<u8>)>> {
        writeln!(self.io.get_mut(), "READ {from} {max}")?;
        self.io.get_mut().flush()?;
        let mut out = Vec::new();
        for line in self.lines_until_end()? {
            let mut parts = line.splitn(4, ' ');
            let offset: u64 = parts.next().and_then(|s| s.parse().ok()).ok_or_else(|| ClientError::Server(line.clone()))?;
            let _ts = parts.next();
            let topic = parts.next().unwrap_or("").to_string();
            let payload = parts.next().and_then(b64_decode).unwrap_or_default();
            out.push((offset, topic, payload));
        }
        Ok(out)
    }

    /// Creates a work queue. Returns false when it already exists.
    pub fn create_queue(&mut self, name: &str, max_deliveries: u32, lease_ms: u64) -> Result<bool> {
        match self.send(&format!("QCREATE {name} {max_deliveries} {lease_ms}"))?.as_str() {
            "OK created" => Ok(true),
            "OK exists" => Ok(false),
            other => Err(ClientError::Server(other.to_string())),
        }
    }

    /// Creates a queue with every option. False when it already exists.
    pub fn queue_create_with(&mut self, queue: &str, options: &QueueSettings) -> Result<bool> {
        let reply = self.send(&options.command("QCREATE", queue)?)?;
        match reply.as_str() {
            "OK created" => Ok(true),
            "OK exists" => Ok(false),
            _ => Err(ClientError::Server(reply)),
        }
    }

    /// Replaces the options of a queue; its messages stay. False when there is no such queue.
    pub fn queue_set(&mut self, queue: &str, options: &QueueSettings) -> Result<bool> {
        let reply = self.send(&options.command("QSET", queue)?)?;
        match reply.as_str() {
            "OK" => Ok(true),
            "ERR no such queue" => Ok(false),
            _ => Err(ClientError::Server(reply)),
        }
    }

    pub fn queue_enqueue(&mut self, queue: &str, topic: &str, payload: &[u8]) -> Result<u64> {
        self.queue_enqueue_with_priority(queue, topic, payload, 0)
    }

    /// Enqueues with a priority from 0 to 9. Higher priorities are dequeued first.
    pub fn queue_enqueue_with_priority(&mut self, queue: &str, topic: &str, payload: &[u8], priority: u8) -> Result<u64> {
        let reply = self.send(&format!("QPUB {queue} {topic} {} {}", b64_encode(payload), priority.min(9)))?;
        Self::expect_ok_number(&reply)
    }

    pub fn queue_dequeue(&mut self, queue: &str, max: usize) -> Result<Vec<Lease>> {
        self.queue_dequeue_wait(queue, max, Duration::ZERO)
    }

    /// Adds partitions, up to `partitions` in all. Group members must join again.
    pub fn partition_grow(&mut self, topic: &str, partitions: u32) -> Result<()> {
        Self::expect_ok_number(&self.send(&format!("PGROW {topic} {partitions}"))?)?;
        Ok(())
    }

    /// Like `queue_dequeue`, but the server waits up to `wait` (at most 30 s) for a message.
    pub fn queue_dequeue_wait(&mut self, queue: &str, max: usize, wait: Duration) -> Result<Vec<Lease>> {
        writeln!(self.io.get_mut(), "QDEQ {queue} {max} {}", wait.as_millis())?;
        self.io.get_mut().flush()?;
        let mut leases = Vec::new();
        for line in self.lines_until_end()? {
            // L <token> <offset> <attempt> <topic> <base64>
            let parts: Vec<&str> = line.splitn(6, ' ').collect();
            if parts.len() != 6 || parts[0] != "L" {
                return Err(ClientError::Server(line));
            }
            let offset: u64 = parts[2].parse().map_err(|_| ClientError::Server(line.clone()))?;
            let attempt: u32 = parts[3].parse().map_err(|_| ClientError::Server(line.clone()))?;
            let payload = b64_decode(parts[5]).ok_or_else(|| ClientError::Server(line.clone()))?;
            leases.push(Lease {
                token: parts[1].to_string(),
                message: Message { offset, topic: parts[4].to_string(), payload, priority: 0, key: None, born_ms: 0 },
                attempt,
                expires_at_ms: 0,
            });
        }
        Ok(leases)
    }

    pub fn queue_ack(&mut self, queue: &str, token: &str) -> Result<bool> {
        Ok(Self::expect_ok_number(&self.send(&format!("QACK {queue} {token}"))?)? == 1)
    }

    pub fn queue_nack(&mut self, queue: &str, token: &str, delay_ms: u64) -> Result<bool> {
        Ok(Self::expect_ok_number(&self.send(&format!("QNACK {queue} {token} {delay_ms}"))?)? == 1)
    }

    pub fn queue_stats(&mut self, queue: &str) -> Result<QueueStats> {
        let reply = self.send(&format!("QSTATS {queue}"))?;
        let body = reply.strip_prefix("STATS ").ok_or_else(|| ClientError::Server(reply.clone()))?;
        let mut v = std::collections::HashMap::new();
        for kv in body.split(' ') {
            if let Some((k, val)) = kv.split_once('=') {
                v.insert(k, val.parse::<usize>().map_err(|_| ClientError::Server(reply.clone()))?);
            }
        }
        let get = |k: &str| v.get(k).copied().ok_or_else(|| ClientError::Server(reply.clone()));
        Ok(QueueStats { ready: get("ready")?, delayed: get("delayed")?, leased: get("leased")?, dead: get("dead")? })
    }

    pub fn queue_replay(&mut self, queue: &str, max: usize) -> Result<u64> {
        let reply = self.send(&format!("QREPLAY {queue} {max}"))?;
        Self::expect_ok_number(&reply)
    }
}

/// Retries `op` on transient I/O errors (connection refused, timeouts, reset). Other errors are returned at once.
pub fn with_retry<T>(attempts: u32, base: Duration, max: Duration, op: impl FnMut(u32) -> Result<T>) -> Result<T> {
    retry(
        attempts,
        base,
        max,
        || 0.5,
        |e: &ClientError| matches!(e, ClientError::Io(io) if matches!(io.kind(), io::ErrorKind::ConnectionRefused | io::ErrorKind::TimedOut | io::ErrorKind::ConnectionReset | io::ErrorKind::UnexpectedEof)),
        std::thread::sleep,
        op,
    )
}

/// Publishes to a queue with retry, and spills to an overflow queue when the server stays unavailable.
/// Returns Ok(true) when sent to the work queue directly, Ok(false) when it went to the overflow queue.
pub fn publish_with_overflow(
    publisher: &mut SpillingPublisher,
    addr: &str,
    queue: &str,
    overflow: &str,
    topic: &str,
    payload: &[u8],
) -> std::result::Result<bool, macbeth_core::spill::SpillError<ClientError>> {
    publisher.publish(
        || {
            let mut c = Client::connect(addr)?;
            c.queue_enqueue(queue, topic, payload).map(|_| ())
        },
        || {
            let mut c = Client::connect(addr)?;
            c.queue_enqueue(overflow, topic, payload).map(|_| ())
        },
        |e: &ClientError| matches!(e, ClientError::Io(_)),
    )
}
