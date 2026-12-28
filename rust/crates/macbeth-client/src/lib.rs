//! Rust client for the MACBETH server line protocol (PING, PUB, READ, QCREATE, QPUB, QDEQ, QACK, QNACK, QSTATS, QREPLAY).
//! Standard library only, plus `macbeth-core` for retry and overflow.

use macbeth_core::queue::{Lease, Message};
use macbeth_core::resilience::retry;
use macbeth_core::spill::SpillingPublisher;
use std::io::{self, BufRead, BufReader, Write};
use std::net::TcpStream;
use std::time::Duration;

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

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

/// One connection to the server. Requests are sequential on a connection.
pub struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    pub fn connect(addr: &str) -> Result<Self> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        let writer = stream.try_clone()?;
        Ok(Self { reader: BufReader::new(stream), writer })
    }

    fn send(&mut self, line: &str) -> Result<String> {
        writeln!(self.writer, "{line}")?;
        self.writer.flush()?;
        let mut reply = String::new();
        if self.reader.read_line(&mut reply)? == 0 {
            return Err(ClientError::Io(io::Error::new(io::ErrorKind::UnexpectedEof, "server closed the connection")));
        }
        Ok(reply.trim_end().to_string())
    }

    fn lines_until_end(&mut self) -> Result<Vec<String>> {
        let mut out = Vec::new();
        loop {
            let mut line = String::new();
            if self.reader.read_line(&mut line)? == 0 {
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
        writeln!(self.writer, "READ {from} {max}")?;
        self.writer.flush()?;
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

    pub fn queue_enqueue(&mut self, queue: &str, topic: &str, payload: &[u8]) -> Result<u64> {
        let reply = self.send(&format!("QPUB {queue} {topic} {}", b64_encode(payload)))?;
        Self::expect_ok_number(&reply)
    }

    pub fn queue_dequeue(&mut self, queue: &str, max: usize) -> Result<Vec<Lease>> {
        writeln!(self.writer, "QDEQ {queue} {max}")?;
        self.writer.flush()?;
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
                message: Message { offset, topic: parts[4].to_string(), payload },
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
