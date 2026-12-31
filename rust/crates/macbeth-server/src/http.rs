//! The messaging part of the HTTP API of the .NET server (`/api/v1`), with the same paths and JSON, on `--http-port`.
//! Every request is turned into commands of the line protocol, so the behaviour, also in a cluster, is that one.
//!
//! Keys in `X-Api-Key`: the admin key may do everything, the reader key may only read.
//! Streams, retained messages, topic ACL, services, tenant state and maintenance are in `http_admin`.

use crate::json::{quote, Json};
use crate::{b64_decode, b64_encode, mqtt, mqtt_tls, run_line, txn, State, TlsWriter};
use macbeth_core::password::equal_ct;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

const MAX_HEAD: u64 = 16 * 1024;
const MAX_BODY: usize = 2 * 1024 * 1024;
/// Exchanges behind the routing rules of queues created over HTTP.
pub(crate) const RULES: [(&str, &str); 5] =
    [("http.direct", "direct"), ("http.topic", "topic"), ("http.fanout", "fanout"), ("http.headers", "headers"), ("http.words", "words")];

pub struct Keys {
    pub admin: Option<String>,
    pub reader: Option<String>,
    /// Hash of the admin key made by the setup wizard.
    pub setup_admin: Option<String>,
    /// The users who log in, and the secrets.
    pub accounts: crate::accounts::Accounts,
}

pub(crate) struct Request {
    pub(crate) method: String,
    path: Vec<String>,
    query: Vec<(String, String)>,
    key: Option<String>,
    bearer: Option<String>,
    pub(crate) body: Vec<u8>,
    close: bool,
    /// The client is on the machine of the server.
    local: bool,
    address: String,
}

impl Request {
    pub(crate) fn query(&self, name: &str) -> Option<&str> {
        self.query.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }

    pub(crate) fn number(&self, name: &str, default: u64) -> Result<u64, Reply> {
        self.query(name).map_or(Ok(default), |v| v.parse().map_err(|_| error(400, &format!("{name} takes a number"))))
    }
}

pub(crate) struct Reply {
    status: u16,
    body: Vec<u8>,
    /// The content type, when it is not JSON.
    kind: Option<&'static str>,
}

pub(crate) fn ok(body: String) -> Reply {
    Reply { status: 200, body: body.into_bytes(), kind: None }
}

pub(crate) fn status(status: u16, body: String) -> Reply {
    Reply { status, body: body.into_bytes(), kind: None }
}

pub(crate) fn error(status: u16, message: &str) -> Reply {
    Reply { status, body: format!("{{\"error\":{}}}", quote(message)).into_bytes(), kind: None }
}

fn percent_decode(text: &str, plus: bool) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => match u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("zz"), 16) {
                Ok(byte) => {
                    out.push(byte);
                    i += 2;
                }
                Err(_) => out.push(b'%'),
            },
            b'+' if plus => out.push(b' '),
            other => out.push(other),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

fn read_line(reader: &mut impl BufRead, budget: &mut u64) -> io::Result<String> {
    let mut line = String::new();
    let n = reader.take(*budget).read_line(&mut line)? as u64;
    if n > 0 && !line.ends_with('\n') {
        return Err(invalid("request head too large"));
    }
    *budget -= n;
    Ok(line.trim_end().to_string())
}

/// None when the client closed the connection between two requests.
fn read_request(reader: &mut impl BufRead) -> io::Result<Option<Request>> {
    let mut budget = MAX_HEAD;
    let first = read_line(reader, &mut budget)?;
    if first.is_empty() {
        return Ok(None);
    }
    let mut words = first.split(' ');
    let (Some(method), Some(target), Some(version)) = (words.next(), words.next(), words.next()) else { return Err(invalid("bad request line")) };
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut request = Request {
        method: method.to_string(),
        path: path.split('/').filter(|p| !p.is_empty()).map(|p| percent_decode(p, false)).collect(),
        query: query
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| p.split_once('=').unwrap_or((p, "")))
            .map(|(n, v)| (percent_decode(n, true), percent_decode(v, true)))
            .collect(),
        key: None,
        bearer: None,
        body: Vec::new(),
        close: version != "HTTP/1.1",
        local: false,
        address: String::new(),
    };
    let (mut length, mut chunked) = (0usize, false);
    loop {
        let header = read_line(reader, &mut budget)?;
        if header.is_empty() {
            break;
        }
        let Some((name, value)) = header.split_once(':') else { return Err(invalid("bad header")) };
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.parse().map_err(|_| invalid("bad content length"))?,
            "transfer-encoding" => chunked = value.eq_ignore_ascii_case("chunked"),
            "x-api-key" => request.key = Some(value.to_string()),
            "authorization" => request.bearer = value.strip_prefix("Bearer ").map(str::to_string),
            "connection" => request.close |= value.eq_ignore_ascii_case("close"),
            _ => {}
        }
    }
    if chunked {
        loop {
            let mut budget = 1024;
            let size = read_line(reader, &mut budget)?;
            let size = usize::from_str_radix(size.split(';').next().unwrap_or("").trim(), 16).map_err(|_| invalid("bad chunk"))?;
            if size > MAX_BODY - request.body.len() {
                return Err(invalid("body too large"));
            }
            let at = request.body.len();
            request.body.resize(at + size, 0);
            reader.read_exact(&mut request.body[at..])?;
            // The end of the chunk, or of the trailers after the last one.
            while !read_line(reader, &mut budget)?.is_empty() && size == 0 {}
            if size == 0 {
                break;
            }
        }
    } else {
        if length > MAX_BODY {
            return Err(invalid("body too large"));
        }
        request.body.resize(length, 0);
        reader.read_exact(&mut request.body)?;
    }
    Ok(Some(request))
}

/// A name that goes into a command: without spaces, so that it cannot become two fields.
pub(crate) fn word(text: &str) -> Result<&str, Reply> {
    if text.is_empty() || text.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(error(400, "names cannot be empty or contain spaces"));
    }
    Ok(text)
}

/// The reply lines of a command, or the HTTP reply for its refusal.
fn command(state: &State, line: &str, transaction: &mut Option<txn::Transaction>) -> Result<Vec<String>, Reply> {
    let mut out = Vec::new();
    run_line(state, line, transaction, &mut out).map_err(|e| error(500, &e.to_string()))?;
    let lines: Vec<String> = String::from_utf8_lossy(&out).lines().map(str::to_string).collect();
    let Some(why) = lines.first().and_then(|l| l.strip_prefix("ERR ")) else { return Ok(lines) };
    let code = if why.starts_with("no such") {
        404
    } else if why.starts_with("not leader") {
        503
    } else if why.starts_with("timeout") {
        504
    } else if why.contains("rebalance") || why.contains("not assigned") || why.contains("another type") {
        409
    } else {
        400
    };
    Err(error(code, why))
}

fn one(state: &State, line: &str) -> Result<String, Reply> {
    Ok(command(state, line, &mut None)?.into_iter().next().unwrap_or_default())
}

fn text(data: &str) -> String {
    quote(&String::from_utf8_lossy(&b64_decode(data).unwrap_or_default()))
}

pub(crate) fn body(request: &Request) -> Result<Json, Reply> {
    std::str::from_utf8(&request.body).ok().and_then(Json::parse).ok_or_else(|| error(400, "the body is not JSON"))
}

pub(crate) fn field<'a>(json: &'a Json, name: &str) -> Result<&'a str, Reply> {
    json.get(name).and_then(Json::text).ok_or_else(|| error(400, &format!("'{name}' is needed")))
}

pub(crate) fn integer(json: &Json, name: &str) -> Result<Option<i64>, Reply> {
    match json.get(name) {
        None | Some(Json::Null) => Ok(None),
        Some(value) => value.integer().filter(|n| *n >= 0).map(Some).ok_or_else(|| error(400, &format!("'{name}' is a number of 0 or more"))),
    }
}

pub(crate) fn required(json: &Json, name: &str) -> Result<i64, Reply> {
    integer(json, name)?.ok_or_else(|| error(400, &format!("'{name}' is needed")))
}

fn payload(json: &Json) -> Result<String, Reply> {
    match json.get("payload").and_then(Json::text) {
        Some(p) if !p.is_empty() => Ok(b64_encode(p.as_bytes())),
        _ => Err(error(400, "'payload' is needed")),
    }
}

/// An optional key as the line protocol takes it: `-` or base64.
fn optional_key(json: &Json) -> String {
    json.get("key").and_then(Json::text).map_or_else(|| "-".to_string(), |k| b64_encode(k.as_bytes()))
}

fn now() -> u64 {
    crate::now_ms()
}

/// The HTTP reply for a change that was not made.
pub(crate) fn refused(e: io::Error) -> Reply {
    let why = e.to_string();
    let why = why.trim().trim_start_matches("ERR ");
    error(if why.starts_with("not leader") { 503 } else if why.starts_with("timeout") { 504 } else if e.kind() == io::ErrorKind::InvalidInput { 400 } else { 500 }, why)
}

fn exchange_kind(name: &str) -> Result<String, Reply> {
    let kind = name.to_ascii_lowercase();
    if ["direct", "topic", "fanout", "headers", "words"].contains(&kind.as_str()) {
        Ok(kind)
    } else {
        Err(error(400, "unknown exchange type"))
    }
}

/// The line command that carries the options of a queue of a request.
fn queue_line(command: &str, name: &str, json: &Json) -> Result<String, Reply> {
    let mut line = format!(
        "{command} {name} {} {}",
        integer(json, "maxDeliveries")?.unwrap_or(5),
        integer(json, "leaseSeconds")?.unwrap_or(30).saturating_mul(1000)
    );
    if let Some(ttl) = integer(json, "messageTtlSeconds")?.filter(|t| *t > 0) {
        line.push_str(&format!(" ttl={}", ttl.saturating_mul(1000)));
    }
    if let Some(max) = integer(json, "maxLength")? {
        line.push_str(&format!(" max={max}"));
    }
    match json.get("overflow") {
        None | Some(Json::Null) => {}
        Some(Json::Text(mode)) if mode == "drop" || mode == "reject" => line.push_str(&format!(" overflow={mode}")),
        Some(_) => return Err(error(400, "overflow is drop or reject")),
    }
    Ok(line)
}

/// `POST /queues`: the queue, and what it takes from `POST /messages`.
fn create_queue(state: &State, request: &Request) -> Result<Reply, Reply> {
    let json = body(request)?;
    let name = word(field(&json, "name")?)?;
    let line = queue_line("QCREATE", name, &json)?;
    // Without rules a queue takes every message published here.
    let mut bindings = Vec::new();
    match json.get("rules") {
        None | Some(Json::Null) => bindings.push((RULES[2], "all".to_string())),
        Some(Json::List(rules)) => {
            for rule in rules {
                let kind = exchange_kind(field(rule, "type")?)?;
                let Some(exchange) = RULES.iter().find(|r| r.1 == kind) else { return Err(error(400, "rules are Direct, Topic, Fanout, Headers or Words")) };
                let pattern = if kind == "fanout" { "all" } else { word(field(rule, "pattern")?)? };
                bindings.push((*exchange, pattern.to_string()));
            }
            if rules.is_empty() {
                bindings.push((RULES[2], "all".to_string()));
            }
        }
        Some(_) => return Err(error(400, "'rules' is a list")),
    }
    if one(state, &line)? == "OK created" {
        for ((exchange, kind), pattern) in bindings {
            one(state, &format!("XDECLARE {exchange} {kind}"))?;
            one(state, &format!("XBIND {exchange} {name} {pattern}"))?;
        }
    }
    Ok(status(201, format!("{{\"name\":{}}}", quote(name))))
}

/// `POST /messages`: appended to the log, and from there into the queues whose rules take it.
fn publish(state: &State, request: &Request) -> Result<Reply, Reply> {
    let json = body(request)?;
    let topic = word(field(&json, "topic")?)?;
    let retain = matches!(json.get("retain"), Some(Json::Bool(true)));
    let key = json.get("key").and_then(Json::text);
    let data = json.get("payload").and_then(Json::text).unwrap_or("");
    let offset = if key.is_none() && !data.is_empty() {
        let stored = one(state, &format!("PUB {topic} {}", b64_encode(data.as_bytes())))?;
        stored.trim_start_matches("OK ").to_string()
    } else {
        // A key, or an empty payload (which clears a retained topic), do not fit in a command of the line protocol.
        if !crate::is_valid_topic_name(topic) {
            return Err(error(400, "bad topic"));
        }
        let mut envelope = macbeth_core::Envelope::new(topic, data.as_bytes().to_vec(), now() as i64);
        envelope.key = key.map(str::to_string);
        match state.cluster.get() {
            Some(cluster) => cluster.publish(&envelope, 2).map_err(|e| error(503, e.reply().trim_start_matches("ERR ")))?.to_string(),
            None => {
                let failed = |e: io::Error| error(500, &e.to_string());
                let offset = state.append(&envelope).map_err(failed)?;
                state.notify(&envelope.topic, &envelope.payload, 2);
                state.feed(&envelope).map_err(failed)?;
                offset.to_string()
            }
        }
    };
    if retain {
        state.set_retained(topic, data.as_bytes(), key).map_err(refused)?;
    }
    Ok(status(202, format!("{{\"offset\":{offset}}}")))
}

fn queues(state: &State, request: &Request, rest: &[&str]) -> Result<Reply, Reply> {
    match (request.method.as_str(), rest) {
        ("POST", []) => create_queue(state, request),
        // Replaces the options, not the rules: the dead-letter topic is kept, what is left out goes back to its default.
        ("PUT", &[name]) => {
            let name = word(name)?;
            let mut line = queue_line("QSET", name, &body(request)?)?;
            if let Some(topic) = state.dead_letter_topics.lock().unwrap().get(name) {
                line.push_str(&format!(" {topic}"));
            }
            match one(state, &line)?.as_str() {
                "OK" => Ok(ok(format!("{{\"name\":{}}}", quote(name)))),
                _ => Err(error(404, "no such queue")),
            }
        }
        ("GET", []) => {
            let mut names: Vec<String> = state.queues.lock().unwrap().keys().cloned().collect();
            names.sort();
            Ok(ok(format!("[{}]", names.iter().map(|n| quote(n)).collect::<Vec<_>>().join(","))))
        }
        ("GET", &[name, "stats"]) => {
            let queues = state.queues.lock().unwrap();
            let s = queues.get(name).ok_or_else(|| error(404, "no such queue"))?.stats();
            Ok(ok(format!("{{\"ready\":{},\"delayed\":{},\"inFlight\":{},\"dead\":{}}}", s.ready, s.delayed, s.leased, s.dead)))
        }
        ("POST", &[name, "dequeue"]) => {
            let asked = request.number("leaseSeconds", 0)?.saturating_mul(1000);
            let (max, wait) = (request.number("max", 1)?.clamp(1, 1000), request.number("waitSeconds", 0)?.min(30) * 1000);
            let lease_ms = state.queues.lock().unwrap().get(name).ok_or_else(|| error(404, "no such queue"))?.options().lease_ms;
            let lease_ms = if asked > 0 { asked } else { lease_ms };
            let lines = command(state, &format!("QDEQ {} {max} {wait} {lease_ms}", word(name)?), &mut None)?;
            let expires = now().saturating_add(lease_ms);
            let leases: Vec<String> = lines
                .iter()
                .filter_map(|l| match l.split(' ').collect::<Vec<_>>()[..] {
                    ["L", token, offset, attempt, topic, data] => Some(format!(
                        "{{\"token\":{},\"offset\":{offset},\"topic\":{},\"payload\":{},\"key\":{},\"attempt\":{attempt},\"expiresAtMs\":{expires}}}",
                        quote(token),
                        quote(topic),
                        text(data),
                        // The line protocol has no field for it: asked to the queue of this node.
                        state.queues.lock().unwrap().get(name).and_then(|q| q.lease_key(token)).map_or_else(|| "null".to_string(), quote)
                    )),
                    _ => None,
                })
                .collect();
            Ok(ok(format!("[{}]", leases.join(","))))
        }
        ("POST", &[name, "ack"]) => {
            let json = body(request)?;
            let reply = one(state, &format!("QACK {} {}", word(name)?, word(field(&json, "token")?)?))?;
            Ok(ok(format!("{{\"acked\":{}}}", reply == "OK 1")))
        }
        ("POST", &[name, "nack"]) => {
            let json = body(request)?;
            let delay = integer(&json, "delaySeconds")?.unwrap_or(0).saturating_mul(1000);
            let reply = one(state, &format!("QNACK {} {} {delay}", word(name)?, word(field(&json, "token")?)?))?;
            Ok(ok(format!("{{\"nacked\":{}}}", reply == "OK 1")))
        }
        ("GET", &[name, "dlq"]) => {
            let (from, max) = (request.number("from", 0)?, request.number("max", 100)?.min(10_000) as usize);
            let queues = state.queues.lock().unwrap();
            let queue = queues.get(name).ok_or_else(|| error(404, "no such queue"))?;
            let dead: Vec<String> = queue
                .dead_letters()
                .iter()
                .filter(|m| m.offset >= from)
                .take(max)
                .map(|m| {
                    let data = String::from_utf8_lossy(macbeth_core::queue::body_of(&m.payload));
                    format!("{{\"offset\":{},\"topic\":{},\"key\":null,\"payload\":{}}}", m.offset, quote(&m.topic), quote(&data))
                })
                .collect();
            Ok(ok(format!("[{}]", dead.join(","))))
        }
        ("POST", &[name, "dlq", "replay"]) => {
            let reply = one(state, &format!("QREPLAY {} {}", word(name)?, request.number("max", 1000)?))?;
            Ok(ok(format!("{{\"replayed\":{}}}", reply.trim_start_matches("OK "))))
        }
        _ => Err(error(404, "not found")),
    }
}

fn exchanges(state: &State, request: &Request, rest: &[&str]) -> Result<Reply, Reply> {
    match (request.method.as_str(), rest) {
        ("GET", []) => {
            let exchanges = state.exchanges.lock().unwrap();
            let all: Vec<String> = exchanges
                .kinds()
                .filter(|(name, _)| !name.starts_with("http."))
                .map(|(name, kind)| {
                    let kind = kind.get(..1).map_or_else(String::new, str::to_ascii_uppercase) + kind.get(1..).unwrap_or("");
                    format!("{{\"name\":{},\"type\":{}}}", quote(name), quote(&kind))
                })
                .collect();
            Ok(ok(format!("[{}]", all.join(","))))
        }
        ("POST", []) => {
            let json = body(request)?;
            let name = word(field(&json, "name")?)?;
            one(state, &format!("XDECLARE {name} {}", exchange_kind(field(&json, "type")?)?))?;
            Ok(ok(format!("{{\"name\":{}}}", quote(name))))
        }
        ("POST", &[name, "bindings"]) => {
            let json = body(request)?;
            one(state, &format!("XBIND {} {} {}", word(name)?, word(field(&json, "queue")?)?, word(field(&json, "pattern")?)?))?;
            Ok(ok(String::new()))
        }
        ("GET", &[name, "bindings"]) => {
            let exchanges = state.exchanges.lock().unwrap();
            let bindings: Vec<String> = exchanges
                .bindings_of(name)
                .map(|(queue, pattern)| format!("{{\"queue\":{},\"pattern\":{}}}", quote(queue), quote(pattern)))
                .collect();
            Ok(ok(format!("[{}]", bindings.join(","))))
        }
        ("DELETE", &[name, "bindings"]) => {
            let (queue, pattern) = (request.query("queue").unwrap_or(""), request.query("pattern").unwrap_or(""));
            let reply = one(state, &format!("XUNBIND {} {} {}", word(name)?, word(queue)?, word(pattern)?))?;
            Ok(status(if reply == "OK 1" { 204 } else { 404 }, String::new()))
        }
        ("POST", &[name, "messages"]) => {
            let json = body(request)?;
            let line = format!("XPUB {} {} {}", word(name)?, word(field(&json, "routingKey")?)?, payload(&json)?);
            let reply = one(state, &line)?;
            Ok(status(202, format!("{{\"queues\":{}}}", reply.trim_start_matches("OK "))))
        }
        _ => Err(error(404, "not found")),
    }
}

/// `OK <generation> <p,p,..|->` as JSON.
fn assignment(reply: &str) -> String {
    let mut words = reply.split(' ').skip(1);
    let generation = words.next().unwrap_or("0");
    let partitions = words.next().filter(|p| *p != "-").unwrap_or("");
    format!("{{\"generation\":{generation},\"partitions\":[{partitions}]}}")
}

fn partitioned(state: &State, request: &Request, rest: &[&str]) -> Result<Reply, Reply> {
    let after_ok = |reply: String| reply.trim_start_matches("OK ").to_string();
    match (request.method.as_str(), rest) {
        ("POST", []) => {
            let json = body(request)?;
            let name = word(field(&json, "name")?)?;
            let count = after_ok(one(state, &format!("PCREATE {name} {}", required(&json, "partitions")?))?);
            Ok(ok(format!("{{\"name\":{},\"partitions\":{count}}}", quote(name))))
        }
        ("GET", []) => {
            let mut names = Vec::new();
            if let Ok(entries) = std::fs::read_dir(&state.partitioned_dir) {
                // A topic lives in the folder `t-<name>`.
                let folders = entries.flatten().filter(|e| e.path().is_dir()).filter_map(|e| e.file_name().into_string().ok());
                names.extend(folders.filter_map(|f| f.strip_prefix("t-").map(str::to_string)));
            }
            names.sort();
            Ok(ok(format!("[{}]", names.iter().map(|n| quote(n)).collect::<Vec<_>>().join(","))))
        }
        ("POST", &[name, "messages"]) => {
            let json = body(request)?;
            let mut line = format!("PPUB {} {} {}", word(name)?, optional_key(&json), payload(&json)?);
            if let Some(producer) = json.get("producerId").and_then(Json::text) {
                line.push_str(&format!(" {} {}", word(producer)?, required(&json, "sequence")?));
            }
            let reply = one(state, &line)?;
            let mut words = reply.split(' ');
            let duplicate = words.next() == Some("DUP");
            let (partition, offset) = (words.next().unwrap_or("0"), words.next().unwrap_or("0"));
            Ok(status(202, format!("{{\"partition\":{partition},\"offset\":{offset},\"duplicate\":{duplicate}}}")))
        }
        ("POST", &[name, "groups", group, "members", member]) => {
            let json = body(request)?;
            let session = integer(&json, "sessionTimeoutMs")?.unwrap_or(30_000).clamp(1, 3_600_000);
            let reply = one(state, &format!("PJOIN {} {} {} {session}", word(name)?, word(group)?, word(member)?))?;
            Ok(ok(assignment(&reply)))
        }
        ("DELETE", &[name, "groups", group, "members", member]) => {
            one(state, &format!("PLEAVE {} {} {}", word(name)?, word(group)?, word(member)?))?;
            Ok(status(204, String::new()))
        }
        ("GET", &[name, "groups", group, "members", member, "records"]) => {
            let line = format!(
                "PPOLL {} {} {} {} {} {}",
                word(name)?,
                word(group)?,
                word(member)?,
                request.number("generation", 0)?,
                request.number("max", 100)?.min(10_000),
                request.number("waitSeconds", 0)?.min(30) * 1000
            );
            let records: Vec<String> = command(state, &line, &mut None)?
                .iter()
                .filter_map(|l| match l.split(' ').collect::<Vec<_>>()[..] {
                    ["R", partition, offset, time, key, data] => Some(format!(
                        "{{\"partition\":{partition},\"offset\":{offset},\"key\":{},\"timestampMs\":{time},\"payload\":{}}}",
                        if key == "-" { "null".to_string() } else { text(key) },
                        text(data)
                    )),
                    _ => None,
                })
                .collect();
            Ok(ok(format!("[{}]", records.join(","))))
        }
        ("PUT", &[name, "partitions"]) => {
            let json = body(request)?;
            let count = after_ok(one(state, &format!("PGROW {} {}", word(name)?, required(&json, "partitions")?))?);
            Ok(ok(format!("{{\"partitions\":{count}}}")))
        }
        ("POST", &[name, "groups", group, "commit"]) => {
            let json = body(request)?;
            let next = required(&json, "nextOffset")?;
            let line = format!(
                "PCOMMIT {} {} {} {} {} {next}",
                word(name)?,
                word(group)?,
                word(field(&json, "member")?)?,
                required(&json, "generation")?,
                required(&json, "partition")?
            );
            one(state, &line)?;
            Ok(ok(format!("{{\"committed\":{next}}}")))
        }
        ("GET", &[name, "groups", group, "lag"]) => {
            let lag = after_ok(one(state, &format!("PLAG {} {}", word(name)?, word(group)?))?);
            Ok(ok(format!("{{\"lag\":{lag}}}")))
        }
        _ => Err(error(404, "not found")),
    }
}

fn transaction(state: &State, request: &Request) -> Result<Reply, Reply> {
    let json = body(request)?;
    let list = |name: &str| match json.get(name) {
        Some(Json::List(items)) => items.as_slice(),
        _ => &[],
    };
    let commit = match json.get("producerId").and_then(Json::text) {
        Some(producer) => format!("TCOMMIT {} {}", word(producer)?, required(&json, "sequence")?),
        None => "TCOMMIT".to_string(),
    };
    let mut lines = Vec::new();
    for message in list("messages") {
        lines.push(format!("TPUB {} {}", word(field(message, "topic")?)?, payload(message)?));
    }
    for message in list("partitioned") {
        lines.push(format!("TPPUB {} {} {}", word(field(message, "topic")?)?, optional_key(message), payload(message)?));
    }
    for o in list("offsets") {
        lines.push(format!(
            "TOFFSET {} {} {} {} {} {}",
            word(field(o, "topic")?)?,
            word(field(o, "group")?)?,
            word(field(o, "member")?)?,
            required(o, "generation")?,
            required(o, "partition")?,
            required(o, "nextOffset")?
        ));
    }
    let mut open = None;
    command(state, "TBEGIN", &mut open)?;
    for line in lines {
        command(state, &line, &mut open)?;
    }
    let reply = command(state, &commit, &mut open)?.into_iter().next().unwrap_or_default();
    if reply == "DUP" {
        return Ok(ok("{\"duplicate\":true,\"offsets\":[],\"partitioned\":[]}".to_string()));
    }
    let mut words = reply.split(' ').skip(1);
    let offsets = words.next().filter(|o| *o != "-").unwrap_or("");
    let stored: Vec<String> = words
        .next()
        .filter(|p| *p != "-")
        .unwrap_or("")
        .split(',')
        .filter_map(|p| p.split_once(':'))
        .map(|(partition, offset)| format!("{{\"partition\":{partition},\"offset\":{offset},\"duplicate\":false}}"))
        .collect();
    Ok(ok(format!("{{\"duplicate\":false,\"offsets\":[{offsets}],\"partitioned\":[{}]}}", stored.join(","))))
}

fn cluster(state: &State, request: &Request, rest: &[&str]) -> Result<Reply, Reply> {
    let Some(node) = state.cluster.get() else { return Err(error(404, "not a cluster node")) };
    let members = |list: Vec<String>| format!("[{}]", list.iter().map(|m| quote(m)).collect::<Vec<_>>().join(","));
    match (request.method.as_str(), rest) {
        ("GET", []) => {
            let line = one(state, "CLUSTER")?;
            let w: Vec<&str> = line.split(' ').collect();
            let [_, id, role, term, leader, ..] = w[..] else { return Err(error(500, "status")) };
            let leader = if leader == "-" { "null".to_string() } else { quote(leader) };
            Ok(ok(format!("{{\"node\":{},\"role\":{},\"term\":{term},\"leader\":{leader},\"members\":{}}}", quote(id), quote(role), members(node.members()))))
        }
        ("GET", &["partitions", topic]) => {
            let reply = one(state, &format!("CLUSTER PARTITIONS {}", word(topic)?))?;
            let leaders: Vec<String> = reply
                .trim_start_matches("OK ")
                .split(',')
                .enumerate()
                .map(|(p, leader)| format!("{{\"partition\":{p},\"leader\":{}}}", if leader == "-" { "null".to_string() } else { quote(leader) }))
                .collect();
            Ok(ok(format!("[{}]", leaders.join(","))))
        }
        ("POST", &["nodes"]) => {
            let json = body(request)?;
            one(state, &format!("CLUSTER ADD {} {}", word(field(&json, "node")?)?, word(field(&json, "address")?)?))?;
            Ok(ok(format!("{{\"members\":{}}}", members(node.members()))))
        }
        ("DELETE", &["nodes", id]) => {
            one(state, &format!("CLUSTER REMOVE {}", word(id)?))?;
            Ok(ok(format!("{{\"members\":{}}}", members(node.members()))))
        }
        _ => Err(error(404, "not found")),
    }
}

/// Refuses who has neither a key nor a session, and writes by who may only read.
fn allowed(keys: &Keys, request: &Request) -> Result<(), Reply> {
    if !administrator(keys, request)? && request.method != "GET" {
        return Err(error(403, "this key may only read"));
    }
    Ok(())
}

/// Whether the key or the session of the request is that of an administrator; refuses who has neither.
fn administrator(keys: &Keys, request: &Request) -> Result<bool, Reply> {
    let is = |key: &Option<String>| key.as_ref().zip(request.key.as_ref()).is_some_and(|(k, sent)| equal_ct(k.as_bytes(), sent.as_bytes()));
    // Without keys (only when started with --allow-anonymous) everybody is an admin.
    let by_setup = keys.setup_admin.as_ref().zip(request.key.as_ref()).is_some_and(|(hash, sent)| equal_ct(hash.as_bytes(), crate::setup::hash_key(sent).as_bytes()));
    let mut admin = by_setup || is(&keys.admin) || (keys.admin.is_none() && keys.setup_admin.is_none());
    if !admin && !is(&keys.reader) {
        let session = request.bearer.as_deref().and_then(|t| keys.accounts.session(t)).ok_or_else(|| error(401, "an API key or a session is needed"))?;
        // As the account is now: removed, its sessions are over; its role is the one it has today.
        let Some((is_admin, must_change)) = keys.accounts.account(&session.user).map_err(refused)? else { return Err(error(401, "an API key or a session is needed")) };
        if must_change {
            return Err(error(423, "The default password must be changed before using the API."));
        }
        admin = is_admin;
    }
    Ok(admin)
}

/// Accounts. Every call, reading included, is for administrators.
fn users(keys: &Keys, request: &Request, rest: &[&str]) -> Result<Reply, Reply> {
    if !administrator(keys, request)? {
        return Err(error(403, "accounts are for administrators"));
    }
    let accounts = &keys.accounts;
    match (request.method.as_str(), rest) {
        ("GET", []) => {
            let users: Vec<String> = accounts
                .accounts()
                .map_err(refused)?
                .iter()
                .map(|(name, role, must_change)| format!("{{\"name\":{},\"role\":{},\"mustChangePassword\":{must_change}}}", quote(name), quote(role)))
                .collect();
            Ok(ok(format!("{{\"users\":[{}]}}", users.join(","))))
        }
        ("PUT", &[name]) => {
            let json = body(request)?;
            let text = |field: &str| json.get(field).and_then(Json::text).unwrap_or("");
            let changed = match json.get("password") {
                None => accounts.set_role(name, text("role")),
                Some(_) => accounts.set_account(name, text("password"), text("role")),
            };
            match changed.map_err(refused)? {
                None => Ok(status(204, String::new())),
                Some(why) => Err(error(400, &why)),
            }
        }
        ("DELETE", &[name]) => {
            if name == crate::accounts::DEFAULT_USER {
                return Err(error(400, "'admin' cannot be removed."));
            }
            if accounts.delete_account(name).map_err(refused)? {
                Ok(status(204, String::new()))
            } else {
                Err(error(404, "not found"))
            }
        }
        _ => Err(error(404, "not found")),
    }
}

/// Login, change of password and logout: no API key, the session is the credential.
fn auth(accounts: &crate::accounts::Accounts, request: &Request, what: &str) -> Result<Reply, Reply> {
    if request.method != "POST" {
        return Err(error(404, "not found"));
    }
    let token = request.bearer.as_deref().unwrap_or("");
    match what {
        "login" => {
            let json = body(request)?;
            let text = |name: &str| json.get(name).and_then(Json::text).unwrap_or("");
            let (name, password) = (text("username"), text("password"));
            if !accounts.may_try(&request.address, name) {
                return Err(error(429, "Too many wrong passwords: try again later."));
            }
            let Some(user) = accounts.check(name, password).map_err(refused)? else {
                accounts.wrong(&request.address, name).map_err(refused)?;
                return Err(error(401, "wrong user or password"));
            };
            accounts.succeeded(&request.address, name);
            // Everybody knows the default password: it is only good on the machine of the server.
            if password == crate::accounts::DEFAULT_PASSWORD && !request.local {
                return Err(error(403, "The default password can only be used from the server itself."));
            }
            let token = accounts.start(name, &user).map_err(refused)?;
            Ok(ok(format!("{{\"token\":{},\"role\":{},\"mustChangePassword\":{}}}", quote(&token), quote(&user.role), user.must_change)))
        }
        "password" => {
            let session = accounts.session(token).ok_or_else(|| error(401, "log in first"))?;
            let json = body(request)?;
            let text = |name: &str| json.get(name).and_then(Json::text).unwrap_or("");
            match accounts.change_password(&session.user, text("currentPassword"), text("newPassword")).map_err(refused)? {
                None => Ok(status(204, String::new())),
                Some(why) => Err(error(400, &why)),
            }
        }
        "logout" => {
            accounts.end(token).map_err(refused)?;
            Ok(status(204, String::new()))
        }
        _ => Err(error(404, "not found")),
    }
}

/// Secrets can be written and removed, and only their names read back.
fn secrets(accounts: &crate::accounts::Accounts, request: &Request, rest: &[&str]) -> Result<Reply, Reply> {
    let named = |name: &str| if crate::accounts::is_valid_secret_name(name) { Ok(()) } else { Err(error(400, "Secret names are 1-128 characters: letters, digits, '.', '_' or '-'.")) };
    match (request.method.as_str(), rest) {
        ("GET", []) => {
            let names: Vec<String> = accounts.secret_names().map_err(refused)?.iter().filter(|n| !crate::accounts::is_internal(n)).map(|n| quote(n)).collect();
            Ok(ok(format!("{{\"names\":[{}]}}", names.join(","))))
        }
        ("PUT", &[name]) => {
            let json = body(request)?;
            let value = field(&json, "value")?;
            if value.is_empty() {
                return Err(error(400, "value is required"));
            }
            named(name)?;
            accounts.set_secret(name, value).map_err(refused)?;
            Ok(ok(format!("{{\"name\":{},\"stored\":true}}", quote(name))))
        }
        ("DELETE", &[name]) => {
            named(name)?;
            Ok(status(if accounts.delete_secret(name).map_err(refused)? { 204 } else { 404 }, String::new()))
        }
        _ => Err(error(404, "not found")),
    }
}

fn route(state: &State, keys: &Keys, request: &Request) -> Result<Reply, Reply> {
    let path: Vec<&str> = request.path.iter().map(String::as_str).collect();
    // As in the .NET server, health is open.
    if request.method == "GET" && path == ["api", "v1", "health"] {
        let mut names: Vec<String> = state.queues.lock().unwrap().keys().cloned().collect();
        names.sort();
        let names: Vec<String> = names.iter().map(|n| quote(n)).collect();
        let next = state.log.lock().unwrap().next_offset();
        let streams: Vec<String> = state.streams.lock().unwrap().rules.keys().map(|n| quote(n)).collect();
        return Ok(ok(format!("{{\"status\":\"ok\",\"logNextOffset\":{next},\"streams\":[{}],\"queues\":[{}]}}", streams.join(","), names.join(","))));
    }
    // As in the .NET server, the pages are open and the account calls check for themselves.
    if request.method == "GET" {
        if let Some((kind, text)) = crate::web::file(&path) {
            return Ok(Reply { status: 200, body: text.to_vec(), kind: Some(kind) });
        }
        if path.first() == Some(&"dashboard") {
            return Err(error(404, "not found"));
        }
    }
    if let ["api", "v1", "auth", what] = path[..] {
        return auth(&keys.accounts, request, what);
    }
    allowed(keys, request)?;
    match &path[..] {
        ["cluster", rest @ ..] => cluster(state, request, rest),
        ["api", "v1", "messages"] if request.method == "POST" => publish(state, request),
        ["api", "v1", "transactions"] if request.method == "POST" => transaction(state, request),
        ["api", "v1", "metrics"] if request.method == "GET" => Ok(ok(crate::metrics::render(state).map_err(|e| error(500, &e.to_string()))?)),
        ["api", "v1", "metrics", "history"] if request.method == "GET" => Ok(ok(crate::history::json(state))),
        ["api", "v1", "queues", rest @ ..] => queues(state, request, rest),
        ["api", "v1", "exchanges", rest @ ..] => exchanges(state, request, rest),
        ["api", "v1", "partitioned", rest @ ..] => partitioned(state, request, rest),
        ["api", "v1", "users", rest @ ..] => users(keys, request, rest),
        ["api", "v1", "secrets", rest @ ..] => secrets(&keys.accounts, request, rest),
        ["api", "v1", "platform", rest @ ..] => crate::platform::route(request, &keys.accounts, rest),
        ["api", "v1", rest @ ..] => crate::http_admin::route(state, request, rest),
        _ => Err(error(404, "not found")),
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        429 => "Too Many Requests",
        413 => "Payload Too Large",
        423 => "Locked",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Internal Server Error",
    }
}

fn connection(stream: TcpStream, state: &State, keys: &Keys, tls: Option<Arc<rustls::ServerConfig>>) -> io::Result<()> {
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;
    stream.set_nodelay(true)?;
    let peer = stream.peer_addr()?.ip();
    let local = peer.is_loopback();
    let (reader, mut writer): (mqtt::ConnReader, Box<dyn Write>) = match tls {
        None => (mqtt::ConnReader::Plain(stream.try_clone()?), Box::new(stream)),
        Some(config) => {
            let read_socket = stream.try_clone()?;
            let link = Arc::new(mqtt_tls::Link::new(config, stream)?);
            (mqtt::ConnReader::Tls(mqtt_tls::LinkReader::new(Arc::clone(&link), read_socket)), Box::new(TlsWriter(link)))
        }
    };
    // An idle or slow client is closed.
    reader.set_timeout(Some(Duration::from_secs(60)));
    let mut reader = BufReader::new(reader);
    while let Some(mut request) = read_request(&mut reader)? {
        request.local = local;
        request.address = peer.to_string();
        let mut refusal = None;
        // The logs of the platform are a stream that ends with the connection.
        if request.method == "GET" && request.path == ["api", "v1", "platform", "logs"] {
            match allowed(keys, &request).and_then(|_| crate::platform::logs(&request, &mut writer)) {
                Ok(sent) => return sent,
                Err(why) => refusal = Some(why),
            }
        }
        let reply = refusal.unwrap_or_else(|| route(state, keys, &request).unwrap_or_else(|refusal| refusal));
        let kind = reply.kind.unwrap_or(if request.path.last().is_some_and(|p| p == "metrics") { "text/plain; version=0.0.4" } else { "application/json" });
        let close = if request.close { "close" } else { "keep-alive" };
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: {close}\r\n\r\n",
            reply.status,
            reason(reply.status),
            reply.body.len()
        );
        writer.write_all(&[head.as_bytes(), &reply.body].concat())?;
        writer.flush()?;
        if request.close {
            break;
        }
    }
    Ok(())
}

pub fn serve(listener: TcpListener, state: Arc<State>, keys: Keys, tls: Option<Arc<rustls::ServerConfig>>) {
    let keys = Arc::new(keys);
    let open = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming().flatten() {
        let Some(slot) = crate::Slot::take(&open, state.max_connections) else { continue };
        let (state, keys, tls) = (Arc::clone(&state), Arc::clone(&keys), tls.clone());
        thread::spawn(move || {
            let _ = connection(stream, &state, &keys, tls);
            drop(slot);
        });
    }
}
