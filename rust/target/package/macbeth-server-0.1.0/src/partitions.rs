//! Line-protocol commands of the partitioned topics (the engine is `macbeth_log::partitioned`).
//!
//!   PCREATE <topic> <partitions>                        -> OK <partitions>
//!   PPUB <topic> <key b64|-> <payload b64> [producer seq] -> OK <partition> <offset> | DUP <partition> <offset>
//!   PJOIN <topic> <group> <member> [session ms]          -> OK <generation> <p,p,...|->
//!   PBEAT <topic> <group> <member>                       -> OK <generation> <p,p,...|->
//!   PLEAVE <topic> <group> <member>                      -> OK
//!   PPOLL <topic> <group> <member> <generation> <max>    -> R <partition> <offset> <ts ms> <key b64|-> <payload b64>, then END
//!   PCOMMIT <topic> <group> <member> <generation> <partition> <next offset> -> OK
//!   PLAG <topic> <group>                                 -> OK <records not committed>
//!   PCOMPACT <topic>                                     -> OK
//!   PGROW <topic> <partitions>                           -> OK <partitions>  (members join again)
//! A member whose generation is old gets `ERR rebalance`: it joins again and uses the new assignment.

use crate::{b64_decode, b64_encode, now_ms, State};
use macbeth_core::frame::Envelope;
use macbeth_log::partitioned::{is_valid_name, Assignment, GroupError, PartitionedTopic, Published, DEFAULT_SESSION_MS};
use std::io::{self, Write};
use std::sync::{Arc, Mutex};

/// Largest number of partitioned topics of one server.
const MAX_TOPICS: usize = 1024;
/// Longest session a member may ask for.
const MAX_SESSION_MS: u64 = 3_600_000;

pub fn is_command(command: &str) -> bool {
    ["PCREATE", "PGROW", "PPUB", "PJOIN", "PBEAT", "PLEAVE", "PPOLL", "PCOMMIT", "PLAG", "PCOMPACT"].iter().any(|c| command.eq_ignore_ascii_case(c))
}

impl State {
    /// The open topic, or None when it was never created.
    pub(crate) fn partitioned(&self, name: &str) -> io::Result<Option<Arc<Mutex<PartitionedTopic>>>> {
        if self.partitioned_dir.as_os_str().is_empty() || !is_valid_name(name) {
            return Ok(None);
        }
        let mut topics = self.partitioned.lock().unwrap();
        if let Some(topic) = topics.get(name) {
            let topic = Arc::clone(topic);
            drop(topics);
            self.attach_groups(name, &topic);
            return Ok(Some(topic));
        }
        let dir = self.partitioned_dir.join(format!("t-{name}"));
        if !dir.join("partitions").exists() {
            return Ok(None);
        }
        let mut topic = PartitionedTopic::open(dir)?;
        topic.fsync = self.fsync;
        topic.set_segments(self.retention.segment_bytes, self.retention.segment_age_ms);
        let topic = Arc::new(Mutex::new(topic));
        topics.insert(name.to_string(), Arc::clone(&topic));
        drop(topics);
        self.attach_groups(name, &topic);
        Ok(Some(topic))
    }

    /// In a cluster with partition groups the records of a topic are read from them.
    fn attach_groups(&self, name: &str, topic: &Mutex<PartitionedTopic>) {
        if let Some(cluster) = self.cluster.get() {
            cluster.attach(name, &mut topic.lock().unwrap());
        }
    }

    /// The topic with at least that many partitions, as a snapshot says.
    pub(crate) fn create_or_grow(&self, name: &str, partitions: u32) -> io::Result<Arc<Mutex<PartitionedTopic>>> {
        match self.partitioned(name)? {
            Some(topic) => {
                let more = partitions > topic.lock().unwrap().partition_count();
                if more {
                    topic.lock().unwrap().grow(partitions)?;
                }
                Ok(topic)
            }
            None => {
                self.create_partitioned(name, partitions)?;
                self.partitioned(name)?.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "partitioned topics are not enabled"))
            }
        }
    }

    fn create_partitioned(&self, name: &str, partitions: u32) -> io::Result<u32> {
        let refuse = |text: &str| Err(io::Error::new(io::ErrorKind::InvalidInput, text.to_string()));
        if self.partitioned_dir.as_os_str().is_empty() {
            return refuse("partitioned topics are not enabled");
        }
        if !is_valid_name(name) {
            return refuse("bad topic name");
        }
        if let Some(topic) = self.partitioned(name)? {
            let existing = topic.lock().unwrap().partition_count();
            return if existing == partitions { Ok(existing) } else { refuse("the topic exists with a different number of partitions") };
        }
        let mut topics = self.partitioned.lock().unwrap();
        if std::fs::read_dir(&self.partitioned_dir).map_or(0, |d| d.count()) >= MAX_TOPICS {
            return refuse("too many topics");
        }
        let mut topic = PartitionedTopic::create(self.partitioned_dir.join(format!("t-{name}")), partitions)?;
        topic.fsync = self.fsync;
        topic.set_segments(self.retention.segment_bytes, self.retention.segment_age_ms);
        topics.entry(name.to_string()).or_insert_with(|| Arc::new(Mutex::new(topic)));
        Ok(partitions)
    }

    pub(crate) fn each_partitioned_named(&self, mut apply: impl FnMut(&str, &PartitionedTopic) -> io::Result<()>) -> io::Result<()> {
        if self.partitioned_dir.as_os_str().is_empty() || !self.partitioned_dir.exists() {
            return Ok(());
        }
        for entry in std::fs::read_dir(&self.partitioned_dir)? {
            let file = entry?.file_name();
            if let Some(name) = file.to_str().and_then(|n| n.strip_prefix("t-")) {
                if let Some(topic) = self.partitioned(name)? {
                    apply(name, &topic.lock().unwrap())?;
                }
            }
        }
        Ok(())
    }

    /// Runs `apply` on every partitioned topic (used by RETAIN).
    pub fn each_partitioned(&self, mut apply: impl FnMut(&mut PartitionedTopic) -> io::Result<usize>) -> io::Result<usize> {
        if self.partitioned_dir.as_os_str().is_empty() || !self.partitioned_dir.exists() {
            return Ok(0);
        }
        let mut total = 0;
        for entry in std::fs::read_dir(&self.partitioned_dir)? {
            let file = entry?.file_name();
            if let Some(name) = file.to_str().and_then(|n| n.strip_prefix("t-")) {
                if let Some(topic) = self.partitioned(name)? {
                    total += apply(&mut topic.lock().unwrap())?;
                }
            }
        }
        Ok(total)
    }
}

fn assignment(out: &mut impl Write, a: &Assignment) -> io::Result<()> {
    let list = a.partitions.iter().map(u32::to_string).collect::<Vec<_>>().join(",");
    writeln!(out, "OK {} {}", a.generation, if list.is_empty() { "-" } else { &list })
}

fn refused(out: &mut impl Write, error: GroupError) -> io::Result<()> {
    match error {
        GroupError::Rebalance => writeln!(out, "ERR rebalance"),
        GroupError::NotAssigned => writeln!(out, "ERR partition not assigned"),
        GroupError::Invalid(text) => writeln!(out, "ERR {text}"),
        GroupError::Io(e) => Err(e),
    }
}

/// Turns a refused request into an ERR line; other I/O errors end the connection.
fn input_error(out: &mut impl Write, error: io::Error) -> io::Result<()> {
    if error.kind() == io::ErrorKind::InvalidInput {
        writeln!(out, "ERR {error}")
    } else {
        Err(error)
    }
}

/// `PC <topic> <partitions>` and `PP <producer|-> <seq> <ts> <topic> <=key|-> <payload>` of the replicated log.
pub(crate) fn apply(state: &State, f: &[&str]) -> io::Result<String> {
    let bad = || io::Error::new(io::ErrorKind::InvalidData, "bad cluster entry");
    match *f {
        ["PC", name, partitions] => match state.create_partitioned(name, partitions.parse().map_err(|_| bad())?) {
            Ok(n) => Ok(format!("OK {n}")),
            Err(e) if e.kind() == io::ErrorKind::InvalidInput => Ok(format!("ERR {e}")),
            Err(e) => Err(e),
        },
        ["PG", name, partitions] => {
            let partitions = partitions.parse().map_err(|_| bad())?;
            let Some(topic) = state.partitioned(name)? else { return Ok("ERR no such topic".to_string()) };
            let grown = topic.lock().unwrap().grow(partitions);
            match grown {
                Ok(n) => Ok(format!("OK {n}")),
                Err(e) if e.kind() == io::ErrorKind::InvalidInput => Ok(format!("ERR {e}")),
                Err(e) => Err(e),
            }
        }
        // A partition group: the partition was chosen by the leader.
        ["PQ", partition, producer, sequence, ts, topic, key, payload] => {
            let envelope = crate::cluster::decode_envelope(ts, topic, key, payload).ok_or_else(bad)?;
            let partition = partition.parse().map_err(|_| bad())?;
            let sequence: u64 = sequence.parse().map_err(|_| bad())?;
            let Some(topic) = state.partitioned(&envelope.topic)? else { return Ok("ERR no such topic".to_string()) };
            let published = topic.lock().unwrap().publish_to(partition, &envelope, (producer != "-").then_some((producer, sequence)));
            match published {
                Ok(Published::Stored { partition, offset }) => Ok(format!("OK {partition} {offset}")),
                Ok(Published::Duplicate { partition, offset }) => Ok(format!("DUP {partition} {offset}")),
                Err(e) if e.kind() == io::ErrorKind::InvalidInput => Ok(format!("ERR {e}")),
                Err(e) => Err(e),
            }
        }
        ["PP", producer, sequence, ts, topic, key, payload] => {
            let envelope = crate::cluster::decode_envelope(ts, topic, key, payload).ok_or_else(bad)?;
            let sequence: u64 = sequence.parse().map_err(|_| bad())?;
            let Some(topic) = state.partitioned(&envelope.topic)? else { return Ok("ERR no such topic".to_string()) };
            let published = topic.lock().unwrap().publish(&envelope, (producer != "-").then_some((producer, sequence)));
            match published {
                Ok(Published::Stored { partition, offset }) => Ok(format!("OK {partition} {offset}")),
                Ok(Published::Duplicate { partition, offset }) => Ok(format!("DUP {partition} {offset}")),
                Err(e) if e.kind() == io::ErrorKind::InvalidInput => Ok(format!("ERR {e}")),
                Err(e) => Err(e),
            }
        }
        _ => Err(bad()),
    }
}

pub fn handle(line: &str, state: &State, out: &mut impl Write) -> io::Result<()> {
    let words: Vec<&str> = line.split_whitespace().collect();
    let command = words[0].to_ascii_uppercase();
    let name = words.get(1).copied().unwrap_or("");
    if command == "PCREATE" {
        let Some(partitions) = words.get(2).and_then(|s| s.parse().ok()) else { return writeln!(out, "ERR usage: PCREATE <topic> <partitions>") };
        return match state.create_partitioned(name, partitions) {
            Ok(n) => writeln!(out, "OK {n}"),
            Err(e) => input_error(out, e),
        };
    }
    let Some(topic) = state.partitioned(name)? else { return writeln!(out, "ERR no such topic") };
    let mut topic = topic.lock().unwrap();
    let number = |i: usize| words.get(i).and_then(|s| s.parse::<u64>().ok());
    match (command.as_str(), words.len()) {
        ("PPUB", 4) | ("PPUB", 6) => {
            let key = match words[2] {
                "-" => None,
                text => match b64_decode(text).and_then(|b| String::from_utf8(b).ok()) {
                    Some(key) => Some(key),
                    None => return writeln!(out, "ERR bad key"),
                },
            };
            let Some(payload) = b64_decode(words[3]) else { return writeln!(out, "ERR bad payload") };
            let producer = match words.len() {
                6 => match number(5) {
                    Some(sequence) => Some((words[4], sequence)),
                    None => return writeln!(out, "ERR bad sequence"),
                },
                _ => None,
            };
            let mut envelope = Envelope::new(name, payload, now_ms() as i64);
            envelope.key = key;
            match topic.publish(&envelope, producer) {
                Ok(Published::Stored { partition, offset }) => writeln!(out, "OK {partition} {offset}"),
                Ok(Published::Duplicate { partition, offset }) => writeln!(out, "DUP {partition} {offset}"),
                Err(e) => input_error(out, e),
            }
        }
        ("PJOIN", 4) | ("PJOIN", 5) => {
            let session = number(4).unwrap_or(DEFAULT_SESSION_MS).clamp(1, MAX_SESSION_MS);
            match topic.join(words[2], words[3], session, now_ms()) {
                Ok(a) => assignment(out, &a),
                Err(e) => refused(out, e),
            }
        }
        ("PBEAT", 4) => match topic.heartbeat(words[2], words[3], now_ms()) {
            Ok(a) => assignment(out, &a),
            Err(e) => refused(out, e),
        },
        ("PLEAVE", 4) => {
            topic.leave(words[2], words[3]);
            writeln!(out, "OK")
        }
        ("PGROW", 3) => match words[2].parse() {
            Ok(n) => match topic.grow(n) {
                Ok(n) => writeln!(out, "OK {n}"),
                Err(e) => input_error(out, e),
            },
            Err(_) => writeln!(out, "ERR bad number"),
        },
        ("PPOLL", 6) | ("PPOLL", 7) => {
            let (Some(generation), Some(max)) = (number(4), number(5)) else { return writeln!(out, "ERR bad number") };
            match topic.poll(words[2], words[3], generation, max.min(10_000) as usize, now_ms()) {
                Ok(records) => {
                    for (partition, r) in records {
                        let key = r.envelope.key.as_ref().map_or_else(|| "-".to_string(), |k| b64_encode(k.as_bytes()));
                        writeln!(out, "R {partition} {} {} {key} {}", r.offset, r.envelope.timestamp_ms, b64_encode(&r.envelope.payload))?;
                    }
                    writeln!(out, "END")
                }
                Err(e) => refused(out, e),
            }
        }
        ("PCOMMIT", 7) => {
            let (Some(generation), Some(partition), Some(next)) = (number(4), number(5), number(6)) else { return writeln!(out, "ERR bad number") };
            let (Ok(partition), Ok(next)) = (u32::try_from(partition), i64::try_from(next)) else { return writeln!(out, "ERR bad number") };
            match topic.commit(words[2], words[3], generation, partition, next, now_ms()) {
                Ok(()) => writeln!(out, "OK"),
                Err(e) => refused(out, e),
            }
        }
        ("PLAG", 3) => writeln!(out, "OK {}", topic.lag(words[2])),
        ("PCOMPACT", 2) => {
            topic.compact()?;
            writeln!(out, "OK")
        }
        _ => writeln!(out, "ERR usage"),
    }
}
