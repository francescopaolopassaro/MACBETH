//! Transactions: messages (main log and partitioned topics) and consumer group offsets that take effect together
//! or not at all. The whole transaction is written to a journal before it is applied; a journal found at start is
//! applied again, each step being skipped when already done. Same rules as the .NET broker.
//!
//! Line protocol (per connection):
//!   TBEGIN                                                          -> OK
//!   TPUB <topic> <payload b64>                                      -> OK
//!   TPPUB <topic> <key b64|-> <payload b64>                         -> OK
//!   TOFFSET <topic> <group> <member> <generation> <partition> <next> -> OK
//!   TCOMMIT [producer seq]                                          -> OK <offsets|-> <partition:offset,...|-> | DUP
//!   TABORT                                                          -> OK

use crate::{b64_decode, b64_encode, now_ms, State};
use macbeth_core::frame::Envelope;
use macbeth_core::topic::is_valid_topic_name;
use macbeth_log::partitioned::{is_valid_name, GroupError, PartitionedTopic, Published};
use macbeth_log::Log;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

const MAX_OPERATIONS: usize = 1000;
const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_PRODUCERS: usize = 10_000;

#[derive(Default)]
pub struct Coordinator {
    /// The journal of the transaction being applied; the producers file is next to it. Empty means not enabled.
    journal: PathBuf,
    producers: HashMap<String, u64>,
    /// A transaction was left half applied: only a restart completes it.
    faulted: bool,
}

impl Coordinator {
    /// Last sequence of every transaction producer, sorted.
    pub(crate) fn producers(&self) -> Vec<(String, u64)> {
        let mut all: Vec<_> = self.producers.iter().map(|(id, s)| (id.clone(), *s)).collect();
        all.sort_unstable();
        all
    }

    /// Replaces them with those of a snapshot.
    pub(crate) fn restore_producers(&mut self, all: Vec<(String, u64)>) -> io::Result<()> {
        self.producers = all.into_iter().collect();
        if !self.journal.as_os_str().is_empty() {
            let text: String = self.producers.iter().map(|(id, s)| format!("{id} {s}\n")).collect();
            write_atomic(&producers_path(&self.journal), &text)?;
        }
        Ok(())
    }
}

/// What a connection has collected between TBEGIN and TCOMMIT.
#[derive(Default)]
pub struct Transaction {
    messages: Vec<Envelope>,
    partitioned: Vec<(String, Envelope)>,
    offsets: Vec<(String, String, String, u64, u32, i64)>,
    bytes: usize,
}

impl Transaction {
    fn len(&self) -> usize {
        self.messages.len() + self.partitioned.len() + self.offsets.len()
    }

    fn fits(&mut self, bytes: usize) -> bool {
        if self.len() >= MAX_OPERATIONS || self.bytes + bytes > MAX_BYTES {
            return false;
        }
        self.bytes += bytes;
        true
    }
}

pub enum Committed {
    Done { offsets: Vec<i64>, partitioned: Vec<(u32, i64)> },
    Duplicate,
    Refused(String),
}

/// Checks a `PCOMMIT topic group member generation partition next` against the leader's members, and returns the
/// operation `O:topic:group:partition:next` to replicate.
pub(crate) fn check_offset(state: &State, words: &[&str]) -> io::Result<Result<String, String>> {
    let [_, topic, group, member, generation, partition, next] = words else { return Ok(Err("usage".into())) };
    let (Ok(generation), Ok(partition), Ok(next)) = (generation.parse(), partition.parse(), next.parse::<i64>()) else {
        return Ok(Err("bad number".into()));
    };
    let Some(open) = state.partitioned(topic)? else { return Ok(Err("no such topic".into())) };
    let checked = open.lock().unwrap().check_commit(group, member, generation, partition, next, now_ms());
    match checked {
        Ok(()) => Ok(Ok(format!("O:{topic}:{group}:{partition}:{next}"))),
        Err(GroupError::Rebalance) => Ok(Err("rebalance".into())),
        Err(GroupError::NotAssigned) => Ok(Err("partition not assigned".into())),
        Err(GroupError::Invalid(text)) => Ok(Err(text.into())),
        Err(GroupError::Io(e)) => Err(e),
    }
}

/// TCOMMIT on a cluster node: the leader checks the offsets, and the whole transaction is one command.
/// `L:ts:topic:key:payload` main log, `P:ts:topic:key:payload` partitioned topic, `O:topic:group:partition:next`.
pub(crate) fn commit_replicated(
    cluster: &crate::cluster::Cluster,
    words: &[&str],
    state: &State,
    open: &mut Option<Transaction>,
    out: &mut impl Write,
) -> io::Result<()> {
    let (producer, sequence) = match words {
        [_] => ("-", 0),
        [_, id, sequence] => match sequence.parse::<u64>() {
            Ok(sequence) if is_valid_name(id) => (*id, sequence),
            _ => return writeln!(out, "ERR bad producer or sequence"),
        },
        _ => return writeln!(out, "ERR usage"),
    };
    let Some(transaction) = open.take() else { return writeln!(out, "ERR no transaction") };
    if cluster.partition_groups() > 0 && !transaction.partitioned.is_empty() {
        return writeln!(out, "ERR with partition groups a transaction cannot publish to partitioned topics");
    }
    if !cluster.is_leader() {
        return writeln!(out, "{}", cluster.not_leader().reply());
    }
    let operation = |kind: &str, e: &Envelope| {
        let key = e.key.as_ref().map_or_else(|| "-".to_string(), |k| format!("={}", b64_encode(k.as_bytes())));
        format!(" {kind}:{}:{}:{key}:{}", e.timestamp_ms, b64_encode(e.topic.as_bytes()), b64_encode(&e.payload))
    };
    let mut entry = format!("TX {producer} {sequence}");
    transaction.messages.iter().for_each(|e| entry.push_str(&operation("L", e)));
    transaction.partitioned.iter().for_each(|(_, e)| entry.push_str(&operation("P", e)));
    for (topic, group, member, generation, partition, next) in &transaction.offsets {
        let (generation, partition, next) = (generation.to_string(), partition.to_string(), next.to_string());
        match check_offset(state, &["PCOMMIT", topic, group, member, &generation, &partition, &next])? {
            Ok(checked) => entry.push_str(&format!(" {checked}")),
            Err(why) => return writeln!(out, "ERR {why}"),
        }
    }
    match cluster.execute(entry) {
        Ok(reply) => writeln!(out, "{reply}"),
        Err(e) => writeln!(out, "{}", e.reply()),
    }
}

/// Applies a committed `TX <producer|-> <seq> <op>...`: all operations, or none when one names a missing topic.
pub(crate) fn apply_replicated(state: &State, f: &[&str], deliver: bool) -> io::Result<String> {
    let bad = || io::Error::new(io::ErrorKind::InvalidData, "bad cluster entry");
    let ["TX", producer, sequence, operations @ ..] = f else { return Err(bad()) };
    let sequence: u64 = sequence.parse().map_err(|_| bad())?;
    let mut coordinator = state.transactions.lock().unwrap();
    if *producer != "-" {
        match coordinator.producers.get(*producer) {
            Some(&last) if sequence <= last => return Ok("DUP".to_string()),
            None if coordinator.producers.len() >= MAX_PRODUCERS => return Ok("ERR too many producers".to_string()),
            _ => {}
        }
    }
    let mut messages = Vec::new();
    let mut partitioned = Vec::new();
    let mut offsets = Vec::new();
    for operation in operations {
        let o: Vec<&str> = operation.split(':').collect();
        match o[..] {
            ["L", ts, topic, key, payload] => messages.push(crate::cluster::decode_envelope(ts, topic, key, payload).ok_or_else(bad)?),
            ["P", ts, topic, key, payload] => partitioned.push(crate::cluster::decode_envelope(ts, topic, key, payload).ok_or_else(bad)?),
            ["O", topic, group, partition, next] => {
                offsets.push((topic, group, partition.parse::<u32>().map_err(|_| bad())?, next.parse::<i64>().map_err(|_| bad())?))
            }
            _ => return Err(bad()),
        }
    }
    let mut names: Vec<String> = partitioned.iter().map(|e| e.topic.clone()).chain(offsets.iter().map(|o| o.0.to_string())).collect();
    names.sort();
    names.dedup();
    let Some(open) = state.open_topics(&names)? else { return Ok("ERR no such topic".to_string()) };
    let mut topics: BTreeMap<String, MutexGuard<'_, PartitionedTopic>> = open.iter().map(|(name, t)| (name.clone(), t.lock().unwrap())).collect();
    let mut log = state.log.lock().unwrap();
    let mut appended = Vec::new();
    for e in &messages {
        appended.push(log.append(e)?);
    }
    let mut placed = Vec::new();
    for e in &partitioned {
        match topics.get_mut(&e.topic).ok_or_else(bad)?.publish(e, None)? {
            Published::Stored { partition, offset } | Published::Duplicate { partition, offset } => placed.push(format!("{partition}:{offset}")),
        }
    }
    for (topic, group, partition, next) in offsets {
        topics.get_mut(topic).ok_or_else(bad)?.store_offset(group, partition, next)?;
    }
    if *producer != "-" {
        coordinator.producers.insert(producer.to_string(), sequence);
    }
    drop(log);
    drop(topics);
    drop(coordinator);
    // At the time of each message, the same on every node; then the dead-letter copies they caused.
    for message in &messages {
        crate::at_time(message.timestamp_ms as u64, || state.feed(message))?;
    }
    state.feed_pending()?;
    if deliver {
        messages.iter().for_each(|e| state.notify(&e.topic, &e.payload, 2));
    }
    let join = |v: Vec<String>| if v.is_empty() { "-".to_string() } else { v.join(",") };
    Ok(format!("OK {} {}", join(appended.iter().map(i64::to_string).collect()), join(placed)))
}

pub fn is_command(command: &str) -> bool {
    ["TBEGIN", "TPUB", "TPPUB", "TOFFSET", "TCOMMIT", "TABORT"].iter().any(|c| command.eq_ignore_ascii_case(c))
}

fn fields(e: &Envelope) -> String {
    let key = e.key.as_ref().map_or_else(|| "-".to_string(), |k| format!("={}", b64_encode(k.as_bytes())));
    format!("{} {} {key} {}", e.timestamp_ms, b64_encode(e.topic.as_bytes()), b64_encode(&e.payload))
}

fn parse_envelope(f: &[&str]) -> Option<Envelope> {
    let text = |s: &str| b64_decode(s).and_then(|b| String::from_utf8(b).ok());
    let [ts, topic, key, payload] = f else { return None };
    let mut e = Envelope::new(text(topic)?, b64_decode(payload)?, ts.parse().ok()?);
    if let Some(key) = key.strip_prefix('=') {
        e.key = Some(text(key)?);
    }
    Some(e)
}

fn write_atomic(path: &Path, text: &str) -> io::Result<()> {
    let tmp = PathBuf::from(format!("{}.tmp", path.display()));
    let mut f = fs::File::create(&tmp)?;
    f.write_all(text.as_bytes())?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp, path)
}

fn producers_path(journal: &Path) -> PathBuf {
    PathBuf::from(format!("{}.producers", journal.display()))
}

fn corrupt() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "the transaction journal cannot be read")
}

/// Does every step of a journal that is not done yet. Returns the main log messages appended now.
fn apply(
    state: &State,
    coordinator: &mut Coordinator,
    log: &mut Log,
    text: &str,
    topics: &mut BTreeMap<String, MutexGuard<'_, PartitionedTopic>>,
) -> io::Result<Vec<Envelope>> {
    let lines: Vec<Vec<&str>> = text.lines().map(|l| l.split(' ').collect()).collect();
    let mut appended = Vec::new();
    {
        for f in lines.iter().filter(|f| f[0] == "L") {
            let offset: i64 = f.get(1).and_then(|s| s.parse().ok()).ok_or_else(corrupt)?;
            if log.next_offset() <= offset {
                let e = parse_envelope(&f[2..]).ok_or_else(corrupt)?;
                log.append(&e)?;
                appended.push(e);
            }
        }
        if state.fsync {
            log.sync()?;
        }
    }
    for f in &lines {
        match f.as_slice() {
            ["P", partition, offset, rest @ ..] => {
                let e = parse_envelope(rest).ok_or_else(corrupt)?;
                let topic = topics.get_mut(&e.topic).ok_or_else(corrupt)?;
                topic.apply(partition.parse().map_err(|_| corrupt())?, offset.parse().map_err(|_| corrupt())?, &e)?;
            }
            ["O", topic, group, partition, next] => {
                let topic = topics.get_mut(*topic).ok_or_else(corrupt)?;
                topic.store_offset(group, partition.parse().map_err(|_| corrupt())?, next.parse().map_err(|_| corrupt())?)?;
            }
            ["I", producer, sequence] => {
                coordinator.producers.insert(producer.to_string(), sequence.parse().map_err(|_| corrupt())?);
                let all: String = coordinator.producers.iter().map(|(id, s)| format!("{id} {s}\n")).collect();
                write_atomic(&producers_path(&coordinator.journal), &all)?;
            }
            _ => {}
        }
    }
    Ok(appended)
}

impl State {
    /// Enables transactions, journaled in `journal`, and completes one that a crash interrupted.
    /// Call after `partitioned_dir` is set and before anything else writes.
    pub fn open_transactions(&self, journal: PathBuf) -> io::Result<()> {
        let mut coordinator = self.transactions.lock().unwrap();
        for line in fs::read_to_string(producers_path(&journal)).unwrap_or_default().lines() {
            if let Some((id, Ok(sequence))) = line.split_once(' ').map(|(id, s)| (id, s.parse())) {
                coordinator.producers.insert(id.to_string(), sequence);
            }
        }
        coordinator.journal = journal.clone();
        // The journal is renamed into place only when complete: it is all there.
        let Ok(text) = fs::read_to_string(&journal) else { return Ok(()) };
        let mut names = Vec::new();
        for f in text.lines().map(|l| l.split(' ').collect::<Vec<_>>()) {
            match f.as_slice() {
                ["P", _, _, rest @ ..] => names.push(parse_envelope(rest).ok_or_else(corrupt)?.topic),
                ["O", topic, ..] => names.push(topic.to_string()),
                _ => {}
            }
        }
        names.sort();
        names.dedup();
        let open = self.open_topics(&names)?.ok_or_else(corrupt)?;
        let mut topics = open.iter().map(|(name, t)| (name.clone(), t.lock().unwrap())).collect();
        // What is applied only now still has to reach the queues of the routing rules.
        let appended = apply(self, &mut coordinator, &mut self.log.lock().unwrap(), &text, &mut topics)?;
        self.to_feed.lock().unwrap().extend(appended);
        fs::remove_file(&journal)
    }

    /// The named partitioned topics, or None when one does not exist.
    fn open_topics(&self, names: &[String]) -> io::Result<Option<Vec<(String, Arc<Mutex<PartitionedTopic>>)>>> {
        let mut open = Vec::new();
        for name in names {
            match self.partitioned(name)? {
                Some(topic) => open.push((name.clone(), topic)),
                None => return Ok(None),
            }
        }
        Ok(Some(open))
    }

    pub fn commit_transaction(&self, transaction: Transaction, producer: Option<(&str, u64)>) -> io::Result<Committed> {
        let refused = |text: &str| Ok(Committed::Refused(text.to_string()));
        // One transaction at a time; then the topics, in name order; then the log.
        let mut coordinator = self.transactions.lock().unwrap();
        if coordinator.journal.as_os_str().is_empty() {
            return refused("transactions are not enabled");
        }
        if coordinator.faulted {
            return refused("a transaction was left half applied: restart the server to complete it");
        }
        if let Some((id, sequence)) = producer {
            if !is_valid_name(id) {
                return refused("bad producer id");
            }
            match coordinator.producers.get(id) {
                Some(&last) if sequence <= last => return Ok(Committed::Duplicate),
                None if coordinator.producers.len() >= MAX_PRODUCERS => return refused("too many producers"),
                _ => {}
            }
        }
        let mut names: Vec<String> =
            transaction.partitioned.iter().map(|(t, _)| t.clone()).chain(transaction.offsets.iter().map(|o| o.0.clone())).collect();
        names.sort();
        names.dedup();
        let Some(open) = self.open_topics(&names)? else { return refused("no such topic") };
        let mut topics: BTreeMap<String, MutexGuard<'_, PartitionedTopic>> = open.iter().map(|(name, t)| (name.clone(), t.lock().unwrap())).collect();

        let mut journal = String::new();
        let mut offsets = Vec::new();
        let mut partitioned = Vec::new();
        // Held until applied, so that no other append takes the offsets written in the journal.
        let mut log = self.log.lock().unwrap();
        for (i, e) in transaction.messages.iter().enumerate() {
            let offset = log.next_offset() + i as i64;
            journal.push_str(&format!("L {offset} {}\n", fields(e)));
            offsets.push(offset);
        }
        let mut ends: HashMap<(&str, u32), i64> = HashMap::new();
        for (name, e) in &transaction.partitioned {
            let topic = topics.get_mut(name).expect("opened above");
            let partition = topic.partition_for(e);
            let offset = *ends.entry((name, partition)).or_insert_with(|| topic.next_offset(partition).unwrap_or(0));
            ends.insert((name, partition), offset + 1);
            journal.push_str(&format!("P {partition} {offset} {}\n", fields(e)));
            partitioned.push((partition, offset));
        }
        for (name, group, member, generation, partition, next) in &transaction.offsets {
            let topic = topics.get_mut(name).expect("opened above");
            match topic.check_commit(group, member, *generation, *partition, *next, now_ms()) {
                Ok(()) => journal.push_str(&format!("O {name} {group} {partition} {next}\n")),
                Err(GroupError::Rebalance) => return refused("rebalance"),
                Err(GroupError::NotAssigned) => return refused("partition not assigned"),
                Err(GroupError::Invalid(text)) => return refused(text),
                Err(GroupError::Io(e)) => return Err(e),
            }
        }
        if let Some((id, sequence)) = producer {
            journal.push_str(&format!("I {id} {sequence}\n"));
        }
        write_atomic(&coordinator.journal, &journal)?;

        let appended = match apply(self, &mut coordinator, &mut log, &journal, &mut topics) {
            Ok(appended) => appended,
            Err(e) => {
                coordinator.faulted = true;
                log.fault();
                topics.values_mut().for_each(|t| t.fault());
                return Err(e);
            }
        };
        fs::remove_file(&coordinator.journal)?;
        drop(log);
        drop(topics);
        drop(coordinator);
        for e in appended {
            self.notify(&e.topic, &e.payload, 2);
            self.feed(&e)?;
        }
        Ok(Committed::Done { offsets, partitioned })
    }
}

/// Handles one transaction command of a connection; `open` is what the connection has collected so far.
pub fn handle(line: &str, state: &State, open: &mut Option<Transaction>, out: &mut impl Write) -> io::Result<()> {
    let words: Vec<&str> = line.split_whitespace().collect();
    let command = words[0].to_ascii_uppercase();
    if command == "TBEGIN" {
        if open.is_some() {
            return writeln!(out, "ERR a transaction is already open");
        }
        *open = Some(Transaction::default());
        return writeln!(out, "OK");
    }
    if command == "TABORT" {
        return if open.take().is_some() { writeln!(out, "OK") } else { writeln!(out, "ERR no transaction") };
    }
    let Some(transaction) = open.as_mut() else { return writeln!(out, "ERR no transaction") };
    match (command.as_str(), words.len()) {
        ("TPUB", 3) => match b64_decode(words[2]) {
            Some(payload) if is_valid_topic_name(words[1]) && transaction.fits(payload.len()) => {
                transaction.messages.push(Envelope::new(words[1], payload, now_ms() as i64));
                writeln!(out, "OK")
            }
            _ => writeln!(out, "ERR bad message or transaction too large"),
        },
        ("TPPUB", 4) => {
            let key = match words[2] {
                "-" => None,
                text => match b64_decode(text).and_then(|b| String::from_utf8(b).ok()) {
                    Some(key) => Some(key),
                    None => return writeln!(out, "ERR bad key"),
                },
            };
            match b64_decode(words[3]) {
                Some(payload) if is_valid_name(words[1]) && transaction.fits(payload.len()) => {
                    let mut e = Envelope::new(words[1], payload, now_ms() as i64);
                    e.key = key;
                    transaction.partitioned.push((words[1].to_string(), e));
                    writeln!(out, "OK")
                }
                _ => writeln!(out, "ERR bad message or transaction too large"),
            }
        }
        ("TOFFSET", 7) => {
            let (Ok(generation), Ok(partition), Ok(next)) = (words[4].parse(), words[5].parse(), words[6].parse::<i64>()) else {
                return writeln!(out, "ERR bad number");
            };
            if !is_valid_name(words[1]) || !is_valid_name(words[2]) || !is_valid_name(words[3]) || !transaction.fits(0) {
                return writeln!(out, "ERR bad name or transaction too large");
            }
            transaction.offsets.push((words[1].into(), words[2].into(), words[3].into(), generation, partition, next));
            writeln!(out, "OK")
        }
        ("TCOMMIT", 1) | ("TCOMMIT", 3) => {
            let producer = match words.len() {
                3 => match words[2].parse() {
                    Ok(sequence) => Some((words[1], sequence)),
                    Err(_) => return writeln!(out, "ERR bad sequence"),
                },
                _ => None,
            };
            let transaction = open.take().expect("checked above");
            match state.commit_transaction(transaction, producer)? {
                Committed::Done { offsets, partitioned } => {
                    let join = |v: Vec<String>| if v.is_empty() { "-".to_string() } else { v.join(",") };
                    writeln!(
                        out,
                        "OK {} {}",
                        join(offsets.iter().map(i64::to_string).collect()),
                        join(partitioned.iter().map(|(p, o)| format!("{p}:{o}")).collect())
                    )
                }
                Committed::Duplicate => writeln!(out, "DUP"),
                Committed::Refused(why) => writeln!(out, "ERR {why}"),
            }
        }
        _ => writeln!(out, "ERR usage"),
    }
}
