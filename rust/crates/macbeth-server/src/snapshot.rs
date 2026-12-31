//! Snapshots of the replicated state, so that the head of the Raft log can be dropped.
//!
//! The message logs are only appended to, so a snapshot does not copy them: it forces them to disk and remembers
//! how long each one was. `raft.snapshot` holds that position and everything else, one item per line:
//!   `SNAP <index> <term> <messages in the main log>`
//!   `T <topic> <partitions> <round robin>`, `E <topic> <partition> <records>`, `S <topic> <producer> <seq> <partition>
//!   <offset>`, `G <topic> <group> <offsets>...`, `X <producer> <seq>` (the same in .NET)
//!   `RQ`, `RR`, `RY`, `RL`, `RZ`, `RA`, `RN` queues, `RX`, `RB` exchanges, `RG` group offsets (Rust only)
//!
//! A follower that needs dropped entries says what it has of each log; the leader sends the records that are missing
//! (`M`, `P`, `N` lines) and then the lines above.

use crate::cluster::{decode_envelope, key_field};
use crate::{b64_decode, b64_encode, State};
use macbeth_core::frame::Envelope;
use macbeth_core::queue::{Lease, Message as Queued, QueueOptions, Saved, WorkQueue};
use macbeth_log::partitioned::PartitionedTopic;
use macbeth_core::Record;
use macbeth_log::{Log, DEFAULT_SEGMENT_BYTES};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::{self, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

const FILE: &str = "raft.snapshot";
/// Most lines and bytes of one chunk (the first line always goes).
const CHUNK_LINES: usize = 512;
const CHUNK_BYTES: usize = 2 * 1024 * 1024;
/// Records read from a segment at once while sending.
const READ_AHEAD: usize = 50_000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Meta {
    pub index: u64,
    pub term: u64,
    /// Messages in the main log.
    pub main: i64,
}

fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "bad snapshot")
}

fn number<T: std::str::FromStr>(text: &str) -> io::Result<T> {
    text.parse().map_err(|_| bad())
}

fn text(base64: &str) -> io::Result<String> {
    b64_decode(base64).and_then(|b| String::from_utf8(b).ok()).ok_or_else(bad)
}

pub fn read(dir: &Path) -> io::Result<Option<(Meta, Vec<String>)>> {
    let content = match std::fs::read_to_string(dir.join(FILE)) {
        Ok(content) => content,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut lines = content.lines();
    let header: Vec<&str> = lines.next().ok_or_else(bad)?.split(' ').collect();
    let ["SNAP", index, term, main] = header[..] else { return Err(bad()) };
    let meta = Meta { index: number(index)?, term: number(term)?, main: number(main)? };
    Ok(Some((meta, lines.map(str::to_owned).collect())))
}

/// Replaces the snapshot atomically.
pub fn write(dir: &Path, meta: Meta, lines: &[String]) -> io::Result<()> {
    let tmp = dir.join("raft.snapshot.tmp");
    {
        let mut file = io::BufWriter::new(std::fs::File::create(&tmp)?);
        writeln!(file, "SNAP {} {} {}", meta.index, meta.term, meta.main)?;
        for line in lines {
            writeln!(file, "{line}")?;
        }
        file.flush()?;
        file.get_ref().sync_all()?;
    }
    std::fs::rename(&tmp, dir.join(FILE))
}

/// (topic, partition) -> records, from the `E` lines.
pub fn positions(lines: &[String]) -> io::Result<BTreeMap<(String, u32), i64>> {
    let mut out = BTreeMap::new();
    for line in lines {
        if let ["E", topic, partition, next] = line.split(' ').collect::<Vec<_>>()[..] {
            out.insert((topic.to_string(), number(partition)?), number(next)?);
        }
    }
    Ok(out)
}

/// Names of the partitioned topics, sorted.
fn topics(state: &State) -> io::Result<Vec<String>> {
    let mut names = Vec::new();
    if !state.partitioned_dir.as_os_str().is_empty() && state.partitioned_dir.exists() {
        for entry in std::fs::read_dir(&state.partitioned_dir)? {
            if let Some(name) = entry?.file_name().to_str().and_then(|n| n.strip_prefix("t-")) {
                names.push(name.to_string());
            }
        }
    }
    names.sort_unstable();
    Ok(names)
}

fn topic(state: &State, name: &str) -> io::Result<Arc<Mutex<PartitionedTopic>>> {
    state.partitioned(name)?.ok_or_else(bad)
}

fn message_fields(m: &Queued) -> String {
    let key = m.key.as_ref().map_or_else(|| "-".to_string(), |k| b64_encode(k.as_bytes()));
    format!("{} {} {} {} {} {key}", m.offset, m.priority, b64_encode(m.topic.as_bytes()), b64_encode(&m.payload), m.born_ms)
}

fn message(fields: &[&str]) -> io::Result<Queued> {
    // Snapshots of version 0.1.0 end after the payload.
    let [offset, priority, topic, payload, ref rest @ ..] = *fields else { return Err(bad()) };
    let (born_ms, key) = match *rest {
        [] => (0, None),
        [born, "-"] => (number(born)?, None),
        [born, key] => (number(born)?, Some(text(key)?)),
        _ => return Err(bad()),
    };
    Ok(Queued { offset: number(offset)?, priority: number(priority)?, topic: text(topic)?, payload: b64_decode(payload).ok_or_else(bad)?, key, born_ms })
}

fn queue_lines(state: &State, out: &mut Vec<String>) {
    let queues = state.queues.lock().unwrap();
    let dead_letter_topics = state.dead_letter_topics.lock().unwrap();
    let mut names: Vec<&String> = queues.keys().collect();
    names.sort_unstable();
    for name in names {
        let queue = &queues[name];
        let options = queue.options();
        let topic = dead_letter_topics.get(name).map_or_else(|| "-".to_string(), |t| b64_encode(t.as_bytes()));
        for item in queue.export() {
            out.push(match item {
                Saved::Counters { next_offset, token_seq, ttl_ms, max_length, reject } => {
                    let ttl = ttl_ms.map_or_else(|| "-".to_string(), |t| t.to_string());
                    let length = crate::length_field(max_length, reject);
                    format!("RQ {name} {} {} {next_offset} {token_seq} {ttl} {topic} {length}", options.max_deliveries, options.lease_ms)
                }
                Saved::Ready(m) => format!("RR {name} {}", message_fields(&m)),
                Saved::ClientData(data) => format!("RC {name} {}", b64_encode(data.as_bytes())),
                Saved::Delayed { visible_at_ms, message, attempts } => format!("RY {name} {visible_at_ms} {attempts} {}", message_fields(&message)),
                Saved::Leased(l) => format!("RL {name} {} {} {} {}", l.token, l.expires_at_ms, l.attempt, message_fields(&l.message)),
                Saved::Dead(m) => format!("RZ {name} {}", message_fields(&m)),
                Saved::Attempts { offset, attempts } => format!("RA {name} {offset} {attempts}"),
                Saved::EnqueuedAt { offset, at_ms } => format!("RN {name} {offset} {at_ms}"),
            });
        }
    }
}

/// Everything that is replicated besides the records of the logs, and how long those logs are.
pub fn export(state: &State) -> io::Result<Vec<String>> {
    let mut out = vec![format!("H {}", state.log.lock().unwrap().next_offset())];
    // Where the logs start, for those that retention has trimmed.
    for name in state.log_names()? {
        let start = state.with_log(&name, |log| Ok(log.start_offset()))?;
        if start > 0 {
            out.push(format!("LS {name} {start}"));
        }
    }
    for name in topics(state)? {
        let topic = topic(state, &name)?;
        let topic = topic.lock().unwrap();
        let (round_robin, producers, groups) = topic.snapshot_state();
        out.push(format!("T {name} {} {round_robin}", topic.partition_count()));
        for partition in 0..topic.partition_count() {
            out.push(format!("E {name} {partition} {}", topic.next_offset(partition).unwrap_or(0)));
        }
        out.extend(producers.into_iter().map(|(id, sequence, partition, offset)| format!("S {name} {id} {sequence} {partition} {offset}")));
        for (group, offsets) in groups {
            let offsets: Vec<String> = offsets.iter().map(i64::to_string).collect();
            out.push(format!("G {name} {group} {}", offsets.join(" ")));
        }
    }
    out.extend(state.transactions.lock().unwrap().producers().into_iter().map(|(id, s)| format!("X {id} {s}")));
    queue_lines(state, &mut out);
    out.extend(state.exchanges.lock().unwrap().export());
    out.extend(state.streams.lock().unwrap().export());
    out.extend(state.export_acl());
    {
        let locks = state.replicated_locks.lock().unwrap();
        if locks.token > 0 {
            out.push(format!("KL {}", locks.token));
            let mut held: Vec<_> = locks.held.iter().collect();
            held.sort_by(|a, b| a.0.cmp(b.0));
            for ((tenant, name), (owner, token, until)) in held {
                out.push(format!("KH {} {} {} {token} {until}", b64_encode(tenant.as_bytes()), b64_encode(name.as_bytes()), b64_encode(owner.as_bytes())));
            }
        }
    }
    for (topic, kept) in state.retained_for("#") {
        let key = kept.key.map_or_else(|| "-".to_string(), |k| b64_encode(k.as_bytes()));
        let more = if kept.properties.is_empty() { String::new() } else { format!(" {}", b64_encode(&kept.properties)) };
        out.push(format!("RM {} {} {key} {}{more}", kept.at_ms, b64_encode(topic.as_bytes()), b64_encode(&kept.payload)));
    }
    let groups = state.groups.lock().unwrap();
    for group in groups.list()? {
        out.push(format!("RG {group} {}", groups.committed(&group)?));
    }
    Ok(out)
}

/// Replaces the state (not the logs, which must already be as long as the snapshot says) with that of the lines.
pub fn load(state: &State, lines: &[String]) -> io::Result<()> {
    state.queues.lock().unwrap().clear();
    state.dead_letter_topics.lock().unwrap().clear();
    state.exchanges.lock().unwrap().clear()?;
    state.streams.lock().unwrap().clear()?;
    *state.replicated_locks.lock().unwrap() = Default::default();
    // All together at once: no moment without the rules.
    let acl = lines.iter().filter_map(|l| l.strip_prefix("AC ")).map(|l| crate::acl_changes::decode(&l.split(' ').collect::<Vec<_>>()).ok_or_else(bad)).collect::<io::Result<Vec<_>>>()?;
    state.load_acl(acl)?;
    for (topic, _) in state.retained_for("#") {
        state.store_retained(&topic, Default::default())?;
    }
    state.groups.lock().unwrap().clear()?;
    state.transactions.lock().unwrap().restore_producers(Vec::new())?;
    for name in state.log_names()? {
        state.with_log(&name, |log| log.set_start(0))?;
    }
    for name in topics(state)? {
        topic(state, &name)?.lock().unwrap().clear_state()?;
    }
    let mut producers = Vec::new();
    for line in lines {
        let f: Vec<&str> = line.split(' ').collect();
        match f[..] {
            ["LS", ..] => {} // applied at the end
            ["MB", ..] => {} // the voters: the cluster layer reads it
            ["NH"] => {} // a .NET snapshot: its retained messages follow (all were cleared above)
            ["H", next] => {
                // Every record may have been trimmed: nothing was sent, the numbering goes on from there.
                if lines.iter().any(|l| l.strip_prefix("LS - ") == Some(next)) {
                    state.log.lock().unwrap().pad_to(number(next)?)?;
                }
                if state.log.lock().unwrap().next_offset() != number(next)? {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "the snapshot does not match the main log"));
                }
            }
            ["T", name, partitions, round_robin] => {
                let topic = state.create_or_grow(name, number(partitions)?)?;
                topic.lock().unwrap().restore_round_robin(number(round_robin)?);
            }
            ["E", name, partition, next] => {
                let log = format!("{name}/{partition}");
                if lines.iter().any(|l| *l == format!("LS {log} {next}")) {
                    state.with_log(&log, |log| log.pad_to(number(next)?))?;
                }
                if topic(state, name)?.lock().unwrap().next_offset(number(partition)?) != Some(number(next)?) {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "the snapshot does not match the log of a partition"));
                }
            }
            ["S", name, id, sequence, partition, offset] => {
                topic(state, name)?.lock().unwrap().restore_producer(id, number(sequence)?, number(partition)?, number(offset)?)?;
            }
            ["G", name, group, ref offsets @ ..] => {
                let topic = topic(state, name)?;
                let mut topic = topic.lock().unwrap();
                for (partition, offset) in offsets.iter().enumerate() {
                    topic.store_offset(group, partition as u32, number(offset)?)?;
                }
            }
            ["X", id, sequence] => producers.push((id.to_string(), number(sequence)?)),
            // Snapshots written before queues had a maximum length lack the last field.
            ["RQ", name, max, lease_ms, next_offset, token_seq, ttl, dead_letter, ref length @ ..] => {
                let mut queue = WorkQueue::new(QueueOptions { max_deliveries: number(max)?, lease_ms: number(lease_ms)? }).map_err(|_| bad())?;
                let ttl_ms = if ttl == "-" { None } else { Some(number(ttl)?) };
                let (max_length, reject) = match length.first() {
                    None | Some(&"-") => (None, false),
                    Some(field) => match crate::parse_length(field) {
                        (Some(n), reject) => (Some(n), reject),
                        _ => return Err(bad()),
                    },
                };
                queue.import(Saved::Counters { next_offset: number(next_offset)?, token_seq: number(token_seq)?, ttl_ms, max_length, reject });
                if dead_letter != "-" {
                    state.dead_letter_topics.lock().unwrap().insert(name.to_string(), text(dead_letter)?);
                }
                state.queues.lock().unwrap().insert(name.to_string(), queue);
            }
            [kind @ ("RR" | "RY" | "RL" | "RZ" | "RA" | "RN" | "RC"), name, ref rest @ ..] => {
                let item = match (kind, rest) {
                    ("RR", m) => Saved::Ready(message(m)?),
                    ("RZ", m) => Saved::Dead(message(m)?),
                    ("RY", [at, attempts, m @ ..]) => Saved::Delayed { visible_at_ms: number(at)?, attempts: number(attempts)?, message: message(m)? },
                    ("RL", [token, expires, attempt, m @ ..]) => {
                        Saved::Leased(Lease { token: token.to_string(), expires_at_ms: number(expires)?, attempt: number(attempt)?, message: message(m)? })
                    }
                    ("RC", [data]) => Saved::ClientData(text(data)?),
                    ("RA", [offset, attempts]) => Saved::Attempts { offset: number(offset)?, attempts: number(attempts)? },
                    ("RN", [offset, at]) => Saved::EnqueuedAt { offset: number(offset)?, at_ms: number(at)? },
                    _ => return Err(bad()),
                };
                state.queues.lock().unwrap().get_mut(name).ok_or_else(bad)?.import(item);
            }
            ["RX" | "RB", ..] => state.exchanges.lock().unwrap().import(&f)?,
            ["AC", ..] => {} // applied together, above
            ["ST", ref rest @ ..] => {
                let (name, rules) = crate::admin::decode_stream(rest).ok_or_else(bad)?;
                state.streams.lock().unwrap().put(name, rules)?;
            }
            ["RM", at, topic, key, payload, ref more @ ..] if more.len() <= 1 => {
                let kept = crate::admin::Kept {
                    payload: crate::b64_decode(payload).ok_or_else(bad)?,
                    key: if key == "-" { None } else { Some(text(key)?) },
                    at_ms: number(at)?,
                    properties: match more.first() {
                        Some(properties) => crate::b64_decode(properties).ok_or_else(bad)?,
                        None => Vec::new(),
                    },
                };
                state.store_retained(&text(topic)?, kept)?;
            }
            ["KL", token] => state.replicated_locks.lock().unwrap().token = number(token)?,
            ["KH", tenant, name, owner, token, until] => {
                state.replicated_locks.lock().unwrap().held.insert((text(tenant)?, text(name)?), (text(owner)?, number(token)?, number(until)?));
            }
            ["RG", group, next] => state.groups.lock().unwrap().commit(group, number(next)?)?,
            _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "the snapshot holds state of another implementation: the cluster mixes them")),
        }
    }
    state.transactions.lock().unwrap().restore_producers(producers)?;
    // Last, when the logs exist and hold what the lines say.
    for line in lines {
        if let ["LS", name, start] = line.split(' ').collect::<Vec<_>>()[..] {
            state.with_log(name, |log| log.set_start(number(start)?))?;
        }
    }
    Ok(())
}

/// Forces to disk what the logs got since `since`, so that the entries that wrote it can be dropped.
pub fn sync_logs(state: &State, main_since: i64, since: &BTreeMap<(String, u32), i64>) -> io::Result<()> {
    state.log.lock().unwrap().sync_from(main_since)?;
    for name in topics(state)? {
        let topic = topic(state, &name)?;
        let topic = topic.lock().unwrap();
        let offsets: Vec<i64> = (0..topic.partition_count()).map(|p| since.get(&(name.clone(), p)).copied().unwrap_or(0)).collect();
        topic.sync_from(&offsets)?;
    }
    Ok(())
}

/// At start, before the files are opened: cuts the logs under `data` back to the snapshot and removes all the rest,
/// which `load` and the replicated log put back.
pub fn cut_back(data: &str, meta: Meta, lines: &[String]) -> io::Result<()> {
    Log::open(data, DEFAULT_SEGMENT_BYTES)?.truncate_to(meta.main)?;
    let positions = positions(lines)?;
    let partitioned = std::path::PathBuf::from(format!("{data}.partitioned"));
    if !partitioned.exists() {
        return if positions.is_empty() { Ok(()) } else { Err(bad()) };
    }
    for entry in std::fs::read_dir(&partitioned)? {
        let entry = entry?;
        let file = entry.file_name();
        let name = file.to_str().and_then(|n| n.strip_prefix("t-")).ok_or_else(bad)?;
        if !positions.contains_key(&(name.to_string(), 0)) {
            std::fs::remove_dir_all(entry.path())?; // created after the snapshot
            continue;
        }
        let count = positions.keys().filter(|(t, _)| t == name).count() as u32;
        std::fs::write(entry.path().join("partitions"), count.to_string())?;
        for child in std::fs::read_dir(entry.path())? {
            let child = child?;
            let file = child.file_name();
            let Some(file) = file.to_str() else { continue };
            match file.strip_prefix('p').and_then(|p| p.parse::<u32>().ok()) {
                Some(partition) => match positions.get(&(name.to_string(), partition)) {
                    Some(&next) => Log::open(child.path(), DEFAULT_SEGMENT_BYTES)?.truncate_to(next)?,
                    None => std::fs::remove_dir_all(child.path())?,
                },
                None if file != "partitions" => std::fs::remove_file(child.path())?,
                None => {}
            }
        }
    }
    Ok(())
}

// ---- sending ----

/// Records read ahead for one follower: (which log, records).
pub type ReadAhead = (String, VecDeque<Record>);

fn record_fields(e: &Envelope) -> String {
    let mut line = format!("{} {} {} {}", e.timestamp_ms, b64_encode(e.topic.as_bytes()), key_field(e.key.as_deref()), b64_encode(&e.payload));
    // MQTT 5.
    if !e.properties.is_empty() {
        line.push(' ');
        line.push_str(&b64_encode(&e.properties));
    }
    line
}

/// The envelope of a record line, with the properties when the line has them.
fn record_envelope(ts: &str, topic: &str, key: &str, payload: &str, more: &[&str]) -> Option<Envelope> {
    let mut envelope = decode_envelope(ts, topic, key, payload)?;
    envelope.properties = match more {
        [] => Vec::new(),
        [properties] => crate::b64_decode(properties)?,
        _ => return None,
    };
    Some(envelope)
}

/// What a follower says it has: `I=<index>;M=<messages>;<topic>/<partition>=<records>;...;K=<state lines>`.
fn parse_have(have: &str) -> HashMap<&str, i64> {
    have.split(';').filter_map(|item| item.split_once('=')).filter_map(|(key, value)| Some((key, value.parse().ok()?))).collect()
}

/// Adds records of one log from `from` up to `end`, as long as the chunk has room.
fn fill(
    lines: &mut Vec<String>,
    ahead: &mut ReadAhead,
    log: &str,
    (from, end): (i64, i64),
    read: impl Fn(i64, usize) -> io::Result<Vec<Record>>,
    prefix: impl Fn(i64) -> String,
) -> io::Result<()> {
    let (mut next, mut bytes) = (from, 0);
    while next < end && lines.len() < CHUNK_LINES && bytes < CHUNK_BYTES {
        if ahead.0 != log || ahead.1.front().is_none_or(|r| r.offset != next) {
            // What was sent before may be asked again (a lost chunk): read from there.
            *ahead = (log.to_string(), read(next, ((end - next) as usize).min(READ_AHEAD))?.into());
            if ahead.1.front().is_none_or(|r| r.offset != next) {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "a record of the snapshot is gone"));
            }
        }
        let record = &ahead.1[0];
        let line = format!("{} {next} {}", prefix(next), record_fields(&record.envelope));
        bytes += line.len();
        lines.push(line);
        ahead.1.pop_front();
        next += 1;
    }
    Ok(())
}

/// The next chunk for a follower that has `have`: (state lines before it, last chunk, lines).
pub fn chunk(state: &State, meta: Meta, snapshot: &[String], have: &str, ahead: &mut ReadAhead) -> io::Result<(u64, bool, Vec<String>)> {
    let mut lines = Vec::new();
    if have.is_empty() {
        return Ok((0, false, lines)); // first ask what it has
    }
    let have = parse_have(have);
    // Where a log started when the snapshot was taken: nothing before that is sent, the follower skips there.
    let starts: HashMap<&str, i64> = snapshot
        .iter()
        .filter_map(|l| l.strip_prefix("LS "))
        .filter_map(|l| l.split_once(' '))
        .filter_map(|(name, start)| Some((name, start.parse().ok()?)))
        .collect();
    let skip = |lines: &mut Vec<String>, name: &str, from: i64| {
        let start = starts.get(name).copied().unwrap_or(0);
        if from >= start {
            return from;
        }
        lines.push(format!("J {name} {start}"));
        start
    };
    let main = have.get("M").copied().unwrap_or(0);
    if main < meta.main {
        let main = skip(&mut lines, "-", main);
        fill(&mut lines, ahead, "M", (main, meta.main), |from, max| state.log.lock().unwrap().read_segment(from, max), |_| "M".to_string())?;
        return Ok((0, false, lines));
    }
    for ((name, partition), &end) in &positions(snapshot)? {
        let key = format!("{name}/{partition}");
        let from = have.get(key.as_str()).copied().unwrap_or(0);
        if from >= end {
            continue;
        }
        let topic = topic(state, name)?;
        let count = snapshot.iter().filter(|l| l.starts_with(&format!("E {name} "))).count();
        lines.push(format!("P {name} {count}"));
        let from = skip(&mut lines, &key, from);
        let read = |from, max| topic.lock().unwrap().read_segment(*partition, from, max);
        fill(&mut lines, ahead, &key, (from, end), read, |_| format!("N {name} {partition}"))?;
        return Ok((0, false, lines));
    }
    let done = if have.get("I") == Some(&(meta.index as i64)) { have.get("K").copied().unwrap_or(0) as usize } else { 0 };
    let start = done.min(snapshot.len());
    let mut bytes = 0;
    for line in &snapshot[start..] {
        if lines.len() >= CHUNK_LINES || (bytes >= CHUNK_BYTES && !lines.is_empty()) {
            break;
        }
        bytes += line.len();
        lines.push(line.clone());
    }
    Ok((start as u64, start + lines.len() == snapshot.len(), lines))
}

// ---- receiving ----

/// A snapshot a follower is taking in. Records go straight into the logs; `abort` cuts them off again.
pub struct Install {
    index: u64,
    main_before: i64,
    before: HashMap<String, Vec<i64>>,
    /// State lines received.
    pub lines: Vec<String>,
}

impl Install {
    pub fn begin(state: &State, index: u64) -> io::Result<Self> {
        let mut before = HashMap::new();
        for name in topics(state)? {
            let topic = topic(state, &name)?;
            let topic = topic.lock().unwrap();
            before.insert(name, (0..topic.partition_count()).map(|p| topic.next_offset(p).unwrap_or(0)).collect());
        }
        Ok(Self { index, main_before: state.log.lock().unwrap().next_offset(), before, lines: Vec::new() })
    }

    /// Takes a chunk. `deliver` gets the messages of the main log that are new here.
    pub fn take(&mut self, state: &State, index: u64, at: u64, lines: &[String], deliver: impl Fn(&Envelope)) -> io::Result<()> {
        if index != self.index {
            self.index = index;
            self.lines.clear(); // a newer snapshot: its state from the start, the records stay
        }
        for line in lines {
            let f: Vec<&str> = line.split(' ').collect();
            match f[..] {
                ["J", name, offset] => {
                    let offset = number(offset)?;
                    state.with_log(name, |log| log.pad_to(offset))?;
                }
                ["M", offset, ts, topic, key, payload, ref more @ ..] => {
                    let envelope = record_envelope(ts, topic, key, payload, more).ok_or_else(bad)?;
                    let offset: i64 = number(offset)?;
                    let mut log = state.log.lock().unwrap();
                    if offset == log.next_offset() {
                        log.append(&envelope)?;
                        drop(log);
                        deliver(&envelope);
                    } else if offset > log.next_offset() {
                        // The leader thinks this node has more than it does: the answer will correct it.
                        return Ok(());
                    }
                }
                ["P", name, partitions] => {
                    state.create_or_grow(name, number(partitions)?)?;
                }
                ["N", name, partition, offset, ts, envelope_topic, key, payload, ref more @ ..] => {
                    let envelope = record_envelope(ts, envelope_topic, key, payload, more).ok_or_else(bad)?;
                    let (partition, offset): (u32, i64) = (number(partition)?, number(offset)?);
                    let topic = topic(state, name)?;
                    let mut topic = topic.lock().unwrap();
                    if topic.next_offset(partition).is_some_and(|next| offset > next) {
                        return Ok(());
                    }
                    topic.append_replica(partition, offset, &envelope)?;
                }
                _ => {
                    // The state lines of a chunk come together; a chunk sent twice is taken once.
                    if at == self.lines.len() as u64 {
                        self.lines.extend_from_slice(lines);
                    }
                    break;
                }
            }
        }
        Ok(())
    }

    /// True when the last chunk has come and the logs are as long as the state says. When they are not (the leader
    /// was wrong about what this node had), the state lines are dropped and asked for again after the records.
    pub fn complete(&mut self, state: &State, done: bool, at: u64, count: usize) -> io::Result<bool> {
        if !done || self.lines.len() as u64 != at + count as u64 {
            return Ok(false);
        }
        let main = state.log.lock().unwrap().next_offset();
        let trimmed = |log: &str, next: i64| self.lines.iter().any(|l| *l == format!("LS {log} {next}"));
        let expected: Option<i64> = self.lines.iter().find_map(|l| l.strip_prefix("H ")).and_then(|n| n.parse().ok());
        let mut whole = expected.is_some_and(|next| next == main || trimmed("-", next));
        let existing = topics(state)?;
        for ((name, partition), next) in positions(&self.lines)? {
            let have = if existing.contains(&name) { topic(state, &name)?.lock().unwrap().next_offset(partition).unwrap_or(0) } else { 0 };
            whole &= have == next || trimmed(&format!("{name}/{partition}"), next);
        }
        if !whole {
            self.lines.clear();
        }
        Ok(whole)
    }

    /// What this node has now, for the leader.
    pub fn have(&self, state: &State) -> io::Result<String> {
        let mut have = format!("I={};M={}", self.index, state.log.lock().unwrap().next_offset());
        for name in topics(state)? {
            let topic = topic(state, &name)?;
            let topic = topic.lock().unwrap();
            for partition in 0..topic.partition_count() {
                have.push_str(&format!(";{name}/{partition}={}", topic.next_offset(partition).unwrap_or(0)));
            }
        }
        have.push_str(&format!(";K={}", self.lines.len()));
        Ok(have)
    }

    /// Cuts off what was received: entries of the replicated log are about to be applied again.
    pub fn abort(self, state: &State) -> io::Result<()> {
        state.log.lock().unwrap().truncate_to(self.main_before)?;
        for name in topics(state)? {
            match self.before.get(&name) {
                Some(offsets) => {
                    let topic = topic(state, &name)?;
                    let mut topic = topic.lock().unwrap();
                    for partition in 0..topic.partition_count() {
                        // A partition added by the snapshot starts empty again.
                        topic.truncate_to(partition, offsets.get(partition as usize).copied().unwrap_or(0))?;
                    }
                }
                None => {
                    state.partitioned.lock().unwrap().remove(&name);
                    std::fs::remove_dir_all(state.partitioned_dir.join(format!("t-{name}")))?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handle;
    use macbeth_log::groups::Groups;

    fn server(name: &str) -> (std::path::PathBuf, State) {
        let dir = std::env::temp_dir().join(format!("macbeth-snap-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut state = State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap());
        state.partitioned_dir = dir.join("partitioned");
        std::fs::create_dir_all(&state.partitioned_dir).unwrap();
        (dir, state)
    }

    fn run(state: &State, line: &str) -> String {
        let mut out = Vec::new();
        handle(line, state, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    }

    /// Sends chunks from `from` to `to` until the snapshot is whole, or until `stop` chunks were taken.
    fn transfer(from: &State, meta: Meta, lines: &[String], to: &State, install: &mut Install, stop: usize) -> bool {
        let mut ahead = ReadAhead::default();
        let mut have = String::new();
        for _ in 0..stop {
            let (at, done, chunk_lines) = chunk(from, meta, lines, &have, &mut ahead).unwrap();
            // A chunk that arrives twice must change nothing.
            install.take(to, meta.index, at, &chunk_lines, |_| {}).unwrap();
            install.take(to, meta.index, at, &chunk_lines, |_| {}).unwrap();
            if done && install.lines.len() as u64 == at + chunk_lines.len() as u64 {
                load(to, &install.lines).unwrap();
                return true;
            }
            have = install.have(to).unwrap();
        }
        false
    }

    #[test]
    fn a_snapshot_moves_the_whole_state_and_an_unfinished_one_leaves_nothing() {
        let ((from_dir, from), (to_dir, to)) = (server("from"), server("to"));
        for i in 0..1200 {
            run(&from, &format!("PUB t/{i} aGk="));
        }
        run(&from, "QCREATE jobs 3 600000 failed");
        for i in 0..900 {
            run(&from, &format!("QPUB jobs t aGk= {}", i % 10));
        }
        run(&from, "QDEQ jobs 2");
        run(&from, "XDECLARE ev headers");
        run(&from, "XBIND ev jobs any,a=1");
        run(&from, "PCREATE orders 3");
        for i in 0..700 {
            run(&from, &format!("PPUB orders - aGk= p {i}"));
        }
        run(&from, "GCOMMIT readers 5");
        from.transactions.lock().unwrap().restore_producers(vec![("tx".to_string(), 4)]).unwrap();
        let lines = export(&from).unwrap();
        let meta = Meta { index: 10, term: 1, main: from.log.lock().unwrap().next_offset() };

        // Stopped half way: the logs go back to what they were.
        run(&to, "PUB t/0 aGk=");
        let mut install = Install::begin(&to, meta.index).unwrap();
        assert!(!transfer(&from, meta, &lines, &to, &mut install, 5));
        assert!(to.log.lock().unwrap().next_offset() > 1);
        install.abort(&to).unwrap();
        assert_eq!(to.log.lock().unwrap().next_offset(), 1);
        assert_eq!(export(&to).unwrap(), vec!["H 1".to_string()]);

        let mut install = Install::begin(&to, meta.index).unwrap();
        assert!(transfer(&from, meta, &lines, &to, &mut install, 100));
        assert_eq!(export(&to).unwrap(), lines);
        assert_eq!(to.log.lock().unwrap().next_offset(), meta.main);
        assert_eq!(run(&to, "READ 1 2000"), run(&from, "READ 1 2000")); // 0 was there before
        assert_eq!(run(&to, "QSTATS jobs"), run(&from, "QSTATS jobs"));
        assert!(run(&to, "PPUB orders - aGk= p 699").starts_with("DUP "));
        std::fs::remove_dir_all(from_dir).unwrap();
        std::fs::remove_dir_all(to_dir).unwrap();
    }

    /// The leader remembers what a follower said it had; the follower may since have lost it (wiped and restarted).
    #[test]
    fn a_leader_with_stale_knowledge_of_a_follower_still_gives_it_everything() {
        let (from_dir, from) = server("stale-from");
        for i in 0..100 {
            run(&from, &format!("PUB t/{i} aGk="));
        }
        run(&from, "PCREATE orders 2");
        for i in 0..50 {
            run(&from, &format!("PPUB orders - aGk= p {i}"));
        }
        let lines = export(&from).unwrap();
        let meta = Meta { index: 10, term: 1, main: from.log.lock().unwrap().next_offset() };

        // Told it has part of the log, all of it, or all of it and some state lines.
        for (n, stale) in ["I=10;M=29", "I=10;M=100;orders/0=25;orders/1=25", "I=10;M=100;orders/0=25;orders/1=25;K=3"].iter().enumerate() {
            let (to_dir, to) = server(&format!("stale-to-{n}"));
            let mut install = Install::begin(&to, meta.index).unwrap();
            let mut ahead = ReadAhead::default();
            let mut have = stale.to_string();
            let mut rounds = 0;
            loop {
                let (at, done, chunk_lines) = chunk(&from, meta, &lines, &have, &mut ahead).unwrap();
                install.take(&to, meta.index, at, &chunk_lines, |_| {}).unwrap();
                if install.complete(&to, done, at, chunk_lines.len()).unwrap() {
                    break;
                }
                have = install.have(&to).unwrap();
                rounds += 1;
                assert!(rounds < 50, "never completed from {stale}");
            }
            load(&to, &install.lines).unwrap();
            assert_eq!(to.log.lock().unwrap().next_offset(), meta.main, "from {stale}");
            assert_eq!(export(&to).unwrap(), lines, "from {stale}");
            std::fs::remove_dir_all(to_dir).unwrap();
        }
        std::fs::remove_dir_all(from_dir).unwrap();
    }
}
