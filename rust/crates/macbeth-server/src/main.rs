//! MACBETH server (Rust), Linux and Windows. Standard library only.
//!
//! Text protocol, one command per line, one TCP connection per client:
//!   PUB <topic> <base64 payload>          -> OK <offset>
//!   READ <from offset> <max records>       -> one line per record: <offset> <timestamp ms> <topic> <base64 payload>, then END
//!   PING                                   -> PONG
//!   QCREATE <queue> <max deliveries> <lease ms> -> OK | ERR ...
//!   QPUB <queue> <topic> <base64 payload>  -> OK <offset>
//!   QDEQ <queue> <max> [lease ms]          -> one line per lease: L <token> <offset> <attempt> <topic> <base64 payload>, then END
//!   QACK <queue> <token>                   -> OK 1 | OK 0 (unknown or expired lease)
//!   QNACK <queue> <token> <delay ms>       -> OK 1 | OK 0
//!   QSTATS <queue>                         -> STATS ready=<n> delayed=<n> leased=<n> dead=<n>
//!   QREPLAY <queue> <max>                  -> OK <count>
//! Queues are kept in memory: they are lost when the server stops. The message log is durable.
//! Usage: macbeth-server [--data DIR] [--port PORT] [--bind ADDR]

use macbeth_core::{is_valid_topic_name, Envelope};
use macbeth_log::{Log, DEFAULT_SEGMENT_BYTES};
use macbeth_core::queue::{QueueOptions, WorkQueue};
use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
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

/// Shared server state: the durable message log and the in-memory work queues.
pub struct State {
    pub log: Mutex<Log>,
    pub queues: Mutex<HashMap<String, WorkQueue>>,
}

impl State {
    pub fn new(log: Log) -> Self {
        Self { log: Mutex::new(log), queues: Mutex::new(HashMap::new()) }
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Queue names: 1 to 64 letters, digits, '-', '_' or '.'.
fn is_valid_queue_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
}

fn handle(line: &str, state: &State, out: &mut impl Write) -> io::Result<()> {
    let mut parts = line.splitn(4, ' ');
    let command = parts.next().unwrap_or("").to_ascii_uppercase();
    match command.as_str() {
        "PING" => writeln!(out, "PONG"),
        "PUB" => {
            let topic = parts.next().unwrap_or("");
            let payload = parts.next().and_then(b64_decode);
            match payload {
                Some(p) if is_valid_topic_name(topic) => {
                    let ts = now_ms() as i64;
                    let offset = state.log.lock().unwrap().append(&Envelope::new(topic, p, ts))?;
                    writeln!(out, "OK {offset}")
                }
                _ => writeln!(out, "ERR bad topic or payload"),
            }
        }
        "READ" => {
            let from: i64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            let max: usize = parts.next().and_then(|s| s.trim().parse().ok()).unwrap_or(100).min(10_000);
            let records = state.log.lock().unwrap().read(from, max)?;
            for r in records {
                writeln!(out, "{} {} {} {}", r.offset, r.envelope.timestamp_ms, r.envelope.topic, b64_encode(&r.envelope.payload))?;
            }
            writeln!(out, "END")
        }
        "QCREATE" => {
            let name = parts.next().unwrap_or("");
            let max = parts.next().and_then(|s| s.trim().parse::<u32>().ok());
            let lease = parts.next().and_then(|s| s.trim().parse::<u64>().ok());
            match (is_valid_queue_name(name), max, lease) {
                (true, Some(max_deliveries), Some(lease_ms)) => {
                    let mut queues = state.queues.lock().unwrap();
                    if queues.contains_key(name) {
                        writeln!(out, "OK exists")
                    } else {
                        match WorkQueue::new(QueueOptions { max_deliveries, lease_ms }) {
                            Ok(q) => {
                                queues.insert(name.to_string(), q);
                                writeln!(out, "OK created")
                            }
                            Err(_) => writeln!(out, "ERR invalid queue options"),
                        }
                    }
                }
                _ => writeln!(out, "ERR usage: QCREATE <queue> <max deliveries> <lease ms>"),
            }
        }
        "QPUB" => {
            let name = parts.next().unwrap_or("");
            let topic = parts.next().unwrap_or("");
            let payload = parts.next().and_then(b64_decode);
            match (payload, is_valid_topic_name(topic)) {
                (Some(p), true) => {
                    let mut queues = state.queues.lock().unwrap();
                    match queues.get_mut(name) {
                        Some(q) => writeln!(out, "OK {}", q.enqueue(topic, &p)),
                        None => writeln!(out, "ERR no such queue"),
                    }
                }
                _ => writeln!(out, "ERR bad topic or payload"),
            }
        }
        "QDEQ" => {
            let name = parts.next().unwrap_or("");
            let max = parts.next().and_then(|s| s.trim().parse::<usize>().ok()).unwrap_or(1).min(1000);
            let mut queues = state.queues.lock().unwrap();
            match queues.get_mut(name) {
                Some(q) => {
                    for lease in q.dequeue(now_ms(), max) {
                        writeln!(out, "L {} {} {} {} {}", lease.token, lease.message.offset, lease.attempt, lease.message.topic, b64_encode(&lease.message.payload))?;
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
                Some(q) => writeln!(out, "OK {}", if q.ack(token) { 1 } else { 0 }),
                None => writeln!(out, "ERR no such queue"),
            }
        }
        "QNACK" => {
            let name = parts.next().unwrap_or("");
            let token = parts.next().unwrap_or("");
            let delay = parts.next().and_then(|s| s.trim().parse::<u64>().ok()).unwrap_or(0);
            let mut queues = state.queues.lock().unwrap();
            match queues.get_mut(name) {
                Some(q) => writeln!(out, "OK {}", if q.nack(now_ms(), token, delay) { 1 } else { 0 }),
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
        "QREPLAY" => {
            let name = parts.next().unwrap_or("");
            let max = parts.next().and_then(|s| s.trim().parse::<usize>().ok()).unwrap_or(1000);
            let mut queues = state.queues.lock().unwrap();
            match queues.get_mut(name) {
                Some(q) => writeln!(out, "OK {}", q.replay_dead_letters(max)),
                None => writeln!(out, "ERR no such queue"),
            }
        }
        _ => writeln!(out, "ERR unknown command"),
    }
}

fn serve(stream: TcpStream, state: Arc<State>) {
    let reader = match stream.try_clone() {
        Ok(s) => BufReader::new(s),
        Err(_) => return,
    };
    let mut writer = io::BufWriter::new(stream);
    for line in reader.lines() {
        let Ok(line) = line else { break };
        if handle(line.trim_end(), &state, &mut writer).is_err() || writer.flush().is_err() {
            break;
        }
    }
}

fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let arg = |name: &str, default: &str| -> String {
        args.iter().position(|a| a == name).and_then(|i| args.get(i + 1)).cloned().unwrap_or_else(|| default.to_string())
    };
    let data = arg("--data", "./data");
    let bind = arg("--bind", "127.0.0.1");
    let port = arg("--port", "1884");

    let state = Arc::new(State::new(Log::open(&data, DEFAULT_SEGMENT_BYTES)?));
    let listener = TcpListener::bind(format!("{bind}:{port}"))?;
    println!("MACBETH server (Rust) listening on {bind}:{port}, data in {data}");
    for stream in listener.incoming().flatten() {
        let state = Arc::clone(&state);
        thread::spawn(move || serve(stream, state));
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
        let state = State::new(Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap());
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
    fn rejects_wildcard_topics() {
        let dir = std::env::temp_dir().join(format!("macbeth-server-w-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = State::new(Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap());
        let mut out = Vec::new();
        handle("PUB a/+ aGk=", &state, &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "ERR bad topic or payload\n");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn queue_commands_lease_ack_and_dead_letter() {
        let dir = std::env::temp_dir().join(format!("macbeth-server-q-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = State::new(Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap());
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
}
