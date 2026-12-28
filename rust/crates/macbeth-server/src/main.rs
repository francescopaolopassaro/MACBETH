//! MACBETH server (Rust), Linux and Windows. Standard library only.
//!
//! Text protocol, one command per line, one TCP connection per client:
//!   PUB <topic> <base64 payload>          -> OK <offset>
//!   READ <from offset> <max records>       -> one line per record: <offset> <timestamp ms> <topic> <base64 payload>, then END
//!   PING                                   -> PONG
//! Usage: macbeth-server [--data DIR] [--port PORT] [--bind ADDR]

use macbeth_core::{is_valid_topic_name, Envelope};
use macbeth_log::{Log, DEFAULT_SEGMENT_BYTES};
use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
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

fn handle(line: &str, log: &Mutex<Log>, out: &mut impl Write) -> io::Result<()> {
    let mut parts = line.splitn(3, ' ');
    match parts.next().unwrap_or("").to_ascii_uppercase().as_str() {
        "PING" => writeln!(out, "PONG"),
        "PUB" => {
            let topic = parts.next().unwrap_or("");
            let payload = parts.next().and_then(b64_decode);
            match payload {
                Some(p) if is_valid_topic_name(topic) => {
                    let ts = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as i64)
                        .unwrap_or(0);
                    let offset = log.lock().unwrap().append(&Envelope::new(topic, p, ts))?;
                    writeln!(out, "OK {offset}")
                }
                _ => writeln!(out, "ERR bad topic or payload"),
            }
        }
        "READ" => {
            let from: i64 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            let max: usize = parts.next().and_then(|s| s.trim().parse().ok()).unwrap_or(100).min(10_000);
            let records = log.lock().unwrap().read(from, max)?;
            for r in records {
                writeln!(out, "{} {} {} {}", r.offset, r.envelope.timestamp_ms, r.envelope.topic, b64_encode(&r.envelope.payload))?;
            }
            writeln!(out, "END")
        }
        _ => writeln!(out, "ERR unknown command"),
    }
}

fn serve(stream: TcpStream, log: Arc<Mutex<Log>>) {
    let reader = match stream.try_clone() {
        Ok(s) => BufReader::new(s),
        Err(_) => return,
    };
    let mut writer = io::BufWriter::new(stream);
    for line in reader.lines() {
        let Ok(line) = line else { break };
        if handle(line.trim_end(), &log, &mut writer).is_err() || writer.flush().is_err() {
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

    let log = Arc::new(Mutex::new(Log::open(&data, DEFAULT_SEGMENT_BYTES)?));
    let listener = TcpListener::bind(format!("{bind}:{port}"))?;
    println!("MACBETH server (Rust) listening on {bind}:{port}, data in {data}");
    for stream in listener.incoming().flatten() {
        let log = Arc::clone(&log);
        thread::spawn(move || serve(stream, log));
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
        let log = Mutex::new(Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap());
        let mut out = Vec::new();
        handle(&format!("PUB sensors/room1 {}", b64_encode(b"21.5")), &log, &mut out).unwrap();
        handle("READ 0 10", &log, &mut out).unwrap();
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
        let log = Mutex::new(Log::open(&dir, DEFAULT_SEGMENT_BYTES).unwrap());
        let mut out = Vec::new();
        handle("PUB a/+ aGk=", &log, &mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "ERR bad topic or payload\n");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
