//! Partitioned topics with consumer groups, the same rules as the .NET `PartitionedTopic`.
//!
//! - A topic has a fixed number of partitions, each an independent log. A key always goes to the same partition
//!   (FNV-1a 32 of its UTF-8 bytes, modulo the partition count); messages without a key rotate.
//! - Members of a group share the partitions evenly, and keep what they had when the group changes (sticky): only
//!   what must move does. Every change raises the generation; a poll or commit with an old generation is refused.
//! - Partitions can be added (never removed); keys may then map elsewhere.
//! - A producer that sends a sequence number can retry safely: a sequence at or below its last one is not appended again.

use crate::{Log, Record, DEFAULT_SEGMENT_BYTES};
use macbeth_core::frame::Envelope;
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

pub const MAX_PARTITIONS: u32 = 256;
pub const MAX_MEMBERS: usize = 1024;
pub const MAX_GROUPS: usize = 1024;
pub const MAX_PRODUCERS: usize = 10_000;
pub const DEFAULT_SESSION_MS: u64 = 30_000;

/// Topic, group and producer names: lower-case letters, digits, '-', '_', '.', 1 to 64, starting and ending with a
/// letter or digit. Lower case only, because names become file names and Windows does not tell case apart.
pub fn is_valid_name(name: &str) -> bool {
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    !name.is_empty()
        && name.len() <= 64
        && name.bytes().all(|b| plain(b) || matches!(b, b'-' | b'_' | b'.'))
        && plain(name.as_bytes()[0])
        && plain(name.as_bytes()[name.len() - 1])
}

/// FNV-1a, 32 bit.
pub fn key_hash(key: &str) -> u32 {
    key.bytes().fold(0x811c_9dc5u32, |h, b| (h ^ u32::from(b)).wrapping_mul(0x0100_0193))
}

#[derive(Debug, PartialEq, Eq)]
pub enum Published {
    Stored { partition: u32, offset: i64 },
    /// The sequence was already accepted. `offset` is -1 when an older sequence is repeated.
    Duplicate { partition: u32, offset: i64 },
}

#[derive(Debug)]
pub enum GroupError {
    /// The member is unknown or its generation is old: join again and use the new assignment.
    Rebalance,
    /// The partition is not assigned to this member.
    NotAssigned,
    Invalid(&'static str),
    Io(io::Error),
}

impl From<io::Error> for GroupError {
    fn from(e: io::Error) -> Self {
        GroupError::Io(e)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment {
    pub generation: u64,
    pub partitions: Vec<u32>,
}

struct Member {
    last_seen_ms: u64,
    timeout_ms: u64,
}

#[derive(Default)]
struct Group {
    generation: u64,
    members: BTreeMap<String, Member>,
    /// Committed (next) offset of each partition.
    offsets: Vec<i64>,
    /// Member that holds each partition, as of generation `assigned_at`.
    owners: Vec<String>,
    assigned_at: u64,
}

#[derive(Clone, Copy)]
struct Last {
    sequence: u64,
    partition: u32,
    offset: i64,
}

/// Where the records of a topic are when they are not in its own logs (the partition groups of a cluster). The
/// consumer side (`read`, `poll`, `check_commit`, `lag`) then reads there; writing and snapshots stay local.
pub trait Remote: Send + Sync {
    /// The first and the next offset of the partition.
    fn bounds(&self, partition: u32) -> (i64, i64);
    fn read(&self, partition: u32, from: i64, max: usize) -> io::Result<Vec<Record>>;
}

pub struct PartitionedTopic {
    remote: Option<std::sync::Arc<dyn Remote>>,
    dir: PathBuf,
    partitions: Vec<Log>,
    groups: HashMap<String, Group>,
    producers: HashMap<String, Last>,
    journal: File,
    journal_lines: usize,
    round_robin: u32,
    /// Force writes to the disk before returning.
    pub fsync: bool,
    segments: (Option<u64>, Option<i64>),
}

fn invalid(text: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, text.to_string())
}

fn write_atomic(path: &Path, text: &str) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)
}

impl PartitionedTopic {
    /// Creates the topic in `dir`, or opens it when it exists with the same partition count.
    pub fn create(dir: impl AsRef<Path>, partitions: u32) -> io::Result<Self> {
        if partitions == 0 || partitions > MAX_PARTITIONS {
            return Err(invalid("a topic has 1 to 256 partitions"));
        }
        let dir = dir.as_ref();
        fs::create_dir_all(dir)?;
        let meta = dir.join("partitions");
        if meta.exists() {
            let topic = Self::open(dir)?;
            if topic.partition_count() != partitions {
                return Err(invalid("the topic exists with a different number of partitions"));
            }
            return Ok(topic);
        }
        write_atomic(&meta, &partitions.to_string())?;
        Self::open(dir)
    }

    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        let count: u32 = fs::read_to_string(dir.join("partitions"))?.trim().parse().map_err(|_| invalid("bad partition count"))?;
        if count == 0 || count > MAX_PARTITIONS {
            return Err(invalid("bad partition count"));
        }
        let partitions = (0..count).map(|p| Log::open(dir.join(format!("p{p}")), DEFAULT_SEGMENT_BYTES)).collect::<io::Result<Vec<_>>>()?;

        let mut groups = HashMap::new();
        for entry in fs::read_dir(&dir)?.filter_map(Result::ok) {
            let file = entry.file_name();
            let Some(name) = file.to_str().and_then(|n| n.strip_prefix("g-")).and_then(|n| n.strip_suffix(".offsets")) else { continue };
            let mut offsets = vec![0i64; count as usize];
            for (p, text) in fs::read_to_string(entry.path())?.split_whitespace().enumerate().take(count as usize) {
                offsets[p] = text.parse().unwrap_or(0);
            }
            groups.insert(name.to_string(), Group { offsets, ..Group::default() });
        }

        // Each line is written before its record. It counts only if the record really reached the partition.
        let journal_path = dir.join("producers.journal");
        let mut producers: HashMap<String, Last> = HashMap::new();
        let text = fs::read_to_string(&journal_path).unwrap_or_default();
        let complete = text.rfind('\n').map_or("", |end| &text[..end]);
        let mut previous: HashMap<String, Option<Last>> = HashMap::new();
        for line in complete.lines() {
            let fields: Vec<&str> = line.split(' ').collect();
            match fields[..] {
                ["S", producer, sequence, partition, offset] => {
                    let (Ok(sequence), Ok(partition), Ok(offset)) = (sequence.parse(), partition.parse::<u32>(), offset.parse::<i64>()) else { continue };
                    if partitions.get(partition as usize).is_some_and(|log| log.next_offset() > offset) {
                        previous.insert(producer.to_string(), producers.insert(producer.to_string(), Last { sequence, partition, offset }));
                    }
                }
                ["C", producer] => match previous.remove(producer) {
                    Some(Some(last)) => {
                        producers.insert(producer.to_string(), last);
                    }
                    Some(None) => {
                        producers.remove(producer);
                    }
                    None => {}
                },
                _ => {}
            }
        }
        let compacted: String = producers.iter().map(|(id, l)| format!("S {id} {} {} {}\n", l.sequence, l.partition, l.offset)).collect();
        write_atomic(&journal_path, &compacted)?;
        let journal = OpenOptions::new().append(true).open(&journal_path)?;
        let journal_lines = producers.len();
        Ok(Self { remote: None, dir, partitions, groups, producers, journal, journal_lines, round_robin: 0, fsync: true, segments: (None, None) })
    }

    pub fn partition_count(&self) -> u32 {
        self.partitions.len() as u32
    }

    pub fn next_offset(&self, partition: u32) -> Option<i64> {
        self.partitions.get(partition as usize).map(Log::next_offset)
    }

    pub fn has_remote(&self) -> bool {
        self.remote.is_some()
    }

    pub fn set_remote(&mut self, remote: std::sync::Arc<dyn Remote>) {
        self.remote = Some(remote);
    }

    /// The first and the next offset that readers see.
    pub fn bounds(&self, partition: u32) -> Option<(i64, i64)> {
        let log = self.partitions.get(partition as usize)?;
        Some(self.remote.as_ref().map_or_else(|| (log.start_offset(), log.next_offset()), |r| r.bounds(partition)))
    }

    pub fn partition_of(&self, key: &str) -> u32 {
        key_hash(key) % self.partition_count()
    }

    fn note(&mut self, line: &str) -> io::Result<()> {
        self.journal.write_all(line.as_bytes())?;
        self.journal_lines += 1;
        if self.fsync {
            self.journal.sync_data()?;
        }
        Ok(())
    }

    fn compact_journal(&mut self) -> io::Result<()> {
        if self.journal_lines <= 1000 + 4 * self.producers.len() {
            return Ok(());
        }
        // The records named by the remaining lines must be on disk before the older lines are dropped.
        for log in &mut self.partitions {
            log.sync()?;
        }
        let path = self.dir.join("producers.journal");
        let text: String = self.producers.iter().map(|(id, l)| format!("S {id} {} {} {}\n", l.sequence, l.partition, l.offset)).collect();
        write_atomic(&path, &text)?;
        self.journal = OpenOptions::new().append(true).open(&path)?;
        self.journal_lines = self.producers.len();
        Ok(())
    }

    /// Appends a message. `producer` is the (id, sequence) of an idempotent producer.
    pub fn publish(&mut self, envelope: &Envelope, producer: Option<(&str, u64)>) -> io::Result<Published> {
        self.store(None, envelope, producer)
    }

    /// Like `publish`, to a partition chosen by the caller.
    pub fn publish_to(&mut self, partition: u32, envelope: &Envelope, producer: Option<(&str, u64)>) -> io::Result<Published> {
        if partition >= self.partition_count() {
            return Err(invalid("no such partition"));
        }
        self.store(Some(partition), envelope, producer)
    }

    fn store(&mut self, chosen: Option<u32>, envelope: &Envelope, producer: Option<(&str, u64)>) -> io::Result<Published> {
        if let Some((id, sequence)) = producer {
            if !is_valid_name(id) {
                return Err(invalid("bad producer id"));
            }
            match self.producers.get(id) {
                Some(last) if sequence == last.sequence => return Ok(Published::Duplicate { partition: last.partition, offset: last.offset }),
                Some(last) if sequence < last.sequence => return Ok(Published::Duplicate { partition: last.partition, offset: -1 }),
                None if self.producers.len() >= MAX_PRODUCERS => return Err(invalid("too many producers")),
                _ => {}
            }
        }
        let partition = chosen.unwrap_or_else(|| self.partition_for(envelope));
        let offset = self.partitions[partition as usize].next_offset();
        if let Some((id, sequence)) = producer {
            self.note(&format!("S {id} {sequence} {partition} {offset}\n"))?;
        }
        let log = &mut self.partitions[partition as usize];
        let appended = log.append(envelope).and_then(|_| if self.fsync { log.sync() } else { Ok(()) });
        if let Err(error) = appended {
            if let Some((id, _)) = producer {
                let _ = self.note(&format!("C {id}\n"));
            }
            return Err(error);
        }
        if let Some((id, sequence)) = producer {
            self.producers.insert(id.to_string(), Last { sequence, partition, offset });
            self.compact_journal()?;
        }
        Ok(Published::Stored { partition, offset })
    }

    /// The partition the next publish of `envelope` goes to.
    pub fn partition_for(&mut self, envelope: &Envelope) -> u32 {
        match &envelope.key {
            Some(key) => self.partition_of(key),
            None => {
                let p = self.round_robin % self.partition_count();
                self.round_robin = self.round_robin.wrapping_add(1);
                p
            }
        }
    }

    /// Appends at `offset` when it is not there yet (used by transactions, which may apply their journal twice).
    pub fn apply(&mut self, partition: u32, offset: i64, envelope: &Envelope) -> io::Result<()> {
        let fsync = self.fsync;
        let log = self.partitions.get_mut(partition as usize).ok_or_else(|| invalid("no such partition"))?;
        if log.next_offset() <= offset {
            log.append(envelope)?;
        }
        if fsync {
            log.sync()?;
        }
        Ok(())
    }

    // ---- snapshots of a replica ----

    /// The state besides the records: (round robin counter, producers as (id, sequence, partition, offset),
    /// group offsets), in a fixed order.
    #[allow(clippy::type_complexity)]
    pub fn snapshot_state(&self) -> (u32, Vec<(String, u64, u32, i64)>, Vec<(String, Vec<i64>)>) {
        let mut producers: Vec<_> = self.producers.iter().map(|(id, l)| (id.clone(), l.sequence, l.partition, l.offset)).collect();
        producers.sort_unstable();
        let mut groups: Vec<_> = self.groups.iter().map(|(name, g)| (name.clone(), g.offsets.clone())).collect();
        groups.sort_unstable();
        (self.round_robin, producers, groups)
    }

    /// Forgets producers and groups, before `restore_*` puts back those of a snapshot.
    pub fn clear_state(&mut self) -> io::Result<()> {
        for name in self.groups.keys() {
            match fs::remove_file(self.dir.join(format!("g-{name}.offsets"))) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        self.groups.clear();
        self.producers.clear();
        self.journal = File::create(self.dir.join("producers.journal"))?;
        self.journal_lines = 0;
        Ok(())
    }

    pub fn restore_round_robin(&mut self, value: u32) {
        self.round_robin = value;
    }

    pub fn restore_producer(&mut self, id: &str, sequence: u64, partition: u32, offset: i64) -> io::Result<()> {
        if !is_valid_name(id) {
            return Err(invalid("bad producer id"));
        }
        self.note(&format!("S {id} {sequence} {partition} {offset}\n"))?;
        self.producers.insert(id.to_string(), Last { sequence, partition, offset });
        Ok(())
    }

    /// Drops the records of `partition` from `offset` on.
    pub fn truncate_to(&mut self, partition: u32, offset: i64) -> io::Result<()> {
        self.partitions.get_mut(partition as usize).ok_or_else(|| invalid("no such partition"))?.truncate_to(offset)
    }

    /// Forces to disk the records from the given offsets (one per partition, 0 where missing) on.
    pub fn sync_from(&self, offsets: &[i64]) -> io::Result<()> {
        self.partitions.iter().enumerate().try_for_each(|(p, log)| log.sync_from(offsets.get(p).copied().unwrap_or(0)))
    }

    /// Records of one segment of a partition, for sending to another replica.
    pub fn read_segment(&self, partition: u32, from: i64, max: usize) -> io::Result<Vec<Record>> {
        self.partitions.get(partition as usize).ok_or_else(|| invalid("no such partition"))?.read_segment(from, max)
    }

    /// Appends a record that another replica stored at `offset`: nothing when it is here already.
    pub fn append_replica(&mut self, partition: u32, offset: i64, envelope: &Envelope) -> io::Result<()> {
        let log = self.partitions.get_mut(partition as usize).ok_or_else(|| invalid("no such partition"))?;
        match log.next_offset() {
            next if offset < next => Ok(()),
            next if offset == next => log.append(envelope).map(|_| ()),
            _ => Err(io::Error::new(io::ErrorKind::InvalidData, "records are missing before this one")),
        }
    }

    pub fn fault(&mut self) {
        self.partitions.iter_mut().for_each(Log::fault);
    }

    pub fn read(&self, partition: u32, from: i64, max: usize) -> io::Result<Vec<Record>> {
        let log = self.partitions.get(partition as usize).ok_or_else(|| invalid("no such partition"))?;
        match &self.remote {
            Some(remote) => remote.read(partition, from, max),
            None => log.read(from, max),
        }
    }

    /// Removes members whose session expired; the generation changes when any is removed.
    fn expire(group: &mut Group, now_ms: u64) {
        let before = group.members.len();
        group.members.retain(|_, m| now_ms.saturating_sub(m.last_seen_ms) <= m.timeout_ms);
        if group.members.len() != before {
            group.generation += 1;
        }
    }

    /// Recomputes who holds what after a change: members keep their partitions up to an even share.
    fn rebalance(group: &mut Group, partitions: u32) {
        if group.assigned_at == group.generation && group.owners.len() == partitions as usize {
            return;
        }
        group.assigned_at = group.generation;
        group.owners.resize(partitions as usize, String::new());
        let members = group.members.len();
        if members == 0 {
            group.owners.iter_mut().for_each(String::clear);
            return;
        }
        let (share, mut larger) = (partitions as usize / members, partitions as usize % members);
        let mut held: BTreeMap<&str, usize> = group.members.keys().map(|m| (m.as_str(), 0)).collect();
        let mut free = Vec::new();
        for (p, owner) in group.owners.iter().enumerate() {
            match held.get_mut(owner.as_str()) {
                Some(n) if *n < share => *n += 1,
                Some(n) if *n == share && larger > 0 => {
                    *n += 1;
                    larger -= 1;
                }
                _ => free.push(p),
            }
        }
        // Those with least come first; `larger` of them end with one more.
        for p in free {
            let (member, n) = held.iter_mut().min_by_key(|(_, n)| **n).expect("members exist");
            *n += 1;
            group.owners[p] = member.to_string();
        }
    }

    fn assignment(group: &mut Group, partitions: u32, member: &str) -> Assignment {
        Self::rebalance(group, partitions);
        let assigned = (0..partitions).filter(|p| group.owners[*p as usize] == member).collect();
        Assignment { generation: group.generation, partitions: assigned }
    }

    /// Adds partitions, up to `count` in all. Members must join again.
    pub fn grow(&mut self, count: u32) -> io::Result<u32> {
        if count < self.partition_count() || count > MAX_PARTITIONS {
            return Err(invalid("the number of partitions can only grow, up to 256"));
        }
        if count == self.partition_count() {
            return Ok(count);
        }
        let added = (self.partition_count()..count)
            .map(|p| Log::open(self.dir.join(format!("p{p}")), DEFAULT_SEGMENT_BYTES))
            .collect::<io::Result<Vec<_>>>()?;
        write_atomic(&self.dir.join("partitions"), &count.to_string())?;
        self.partitions.extend(added);
        self.set_segments(self.segments.0, self.segments.1);
        for group in self.groups.values_mut() {
            group.offsets.resize(count as usize, 0);
            group.generation += 1;
        }
        Ok(count)
    }

    /// True when the member would get records, or must learn of a change, by polling now.
    pub fn has_records(&mut self, group: &str, member: &str, generation: u64) -> bool {
        let count = self.partition_count();
        let Some(g) = self.groups.get_mut(group) else { return true };
        if g.generation != generation || !g.members.contains_key(member) {
            return true;
        }
        let assigned = Self::assignment(g, count, member).partitions;
        let (remote, partitions) = (&self.remote, &self.partitions);
        assigned.iter().any(|&p| {
            let next = remote.as_ref().map_or_else(|| partitions[p as usize].next_offset(), |r| r.bounds(p).1);
            next > g.offsets[p as usize]
        })
    }

    /// Adds a member (or refreshes it) and returns its assignment.
    pub fn join(&mut self, group: &str, member: &str, timeout_ms: u64, now_ms: u64) -> Result<Assignment, GroupError> {
        if !is_valid_name(group) || !is_valid_name(member) {
            return Err(GroupError::Invalid("bad group or member name"));
        }
        let count = self.partition_count();
        if !self.groups.contains_key(group) && self.groups.len() >= MAX_GROUPS {
            return Err(GroupError::Invalid("too many groups"));
        }
        let g = self.groups.entry(group.to_string()).or_insert_with(|| Group { offsets: vec![0; count as usize], ..Group::default() });
        Self::expire(g, now_ms);
        if !g.members.contains_key(member) {
            if g.members.len() >= MAX_MEMBERS {
                return Err(GroupError::Invalid("too many members"));
            }
            g.generation += 1;
        }
        g.members.insert(member.to_string(), Member { last_seen_ms: now_ms, timeout_ms });
        Ok(Self::assignment(g, count, member))
    }

    /// The group, after expiry, with `member` marked alive.
    fn alive<'a>(groups: &'a mut HashMap<String, Group>, group: &str, member: &str, now_ms: u64) -> Result<&'a mut Group, GroupError> {
        let g = groups.get_mut(group).ok_or(GroupError::Rebalance)?;
        Self::expire(g, now_ms);
        g.members.get_mut(member).ok_or(GroupError::Rebalance)?.last_seen_ms = now_ms;
        Ok(g)
    }

    pub fn heartbeat(&mut self, group: &str, member: &str, now_ms: u64) -> Result<Assignment, GroupError> {
        let count = self.partition_count();
        let g = Self::alive(&mut self.groups, group, member, now_ms)?;
        Ok(Self::assignment(g, count, member))
    }

    pub fn leave(&mut self, group: &str, member: &str) {
        if let Some(g) = self.groups.get_mut(group) {
            if g.members.remove(member).is_some() {
                g.generation += 1;
            }
        }
    }

    /// Records of the member's partitions from the committed offsets, at most `max` in all, shared between partitions.
    pub fn poll(&mut self, group: &str, member: &str, generation: u64, max: usize, now_ms: u64) -> Result<Vec<(u32, Record)>, GroupError> {
        let count = self.partition_count();
        let g = Self::alive(&mut self.groups, group, member, now_ms)?;
        if g.generation != generation {
            return Err(GroupError::Rebalance);
        }
        let assigned = Self::assignment(g, count, member).partitions;
        let mut out = Vec::new();
        for (i, &p) in assigned.iter().enumerate() {
            let share = (max - out.len()).div_ceil(assigned.len() - i);
            if share > 0 {
                let records = match &self.remote {
                    Some(remote) => remote.read(p, g.offsets[p as usize], share)?,
                    None => self.partitions[p as usize].read(g.offsets[p as usize], share)?,
                };
                for record in records {
                    out.push((p, record));
                }
            }
        }
        Ok(out)
    }

    /// Persists `next` as the group's next offset in `partition`.
    pub fn commit(&mut self, group: &str, member: &str, generation: u64, partition: u32, next: i64, now_ms: u64) -> Result<(), GroupError> {
        self.check_commit(group, member, generation, partition, next, now_ms)?;
        Ok(self.store_offset(group, partition, next)?)
    }

    /// The checks of `commit`, without storing.
    pub fn check_commit(&mut self, group: &str, member: &str, generation: u64, partition: u32, next: i64, now_ms: u64) -> Result<(), GroupError> {
        let count = self.partition_count();
        let (_, end) = self.bounds(partition).ok_or(GroupError::Invalid("no such partition"))?;
        let g = Self::alive(&mut self.groups, group, member, now_ms)?;
        if g.generation != generation {
            return Err(GroupError::Rebalance);
        }
        if !Self::assignment(g, count, member).partitions.contains(&partition) {
            return Err(GroupError::NotAssigned);
        }
        if next < 0 || next > end {
            return Err(GroupError::Invalid("offset out of range"));
        }
        Ok(())
    }

    /// Persists a checked offset. The group is created when missing (recovery, before any member has joined).
    pub fn store_offset(&mut self, group: &str, partition: u32, next: i64) -> io::Result<()> {
        let count = self.partition_count() as usize;
        let g = self.groups.entry(group.to_string()).or_insert_with(|| Group { offsets: vec![0; count], ..Group::default() });
        let mut offsets = g.offsets.clone();
        *offsets.get_mut(partition as usize).ok_or_else(|| invalid("no such partition"))? = next;
        let text = offsets.iter().map(i64::to_string).collect::<Vec<_>>().join(" ");
        write_atomic(&self.dir.join(format!("g-{group}.offsets")), &text)?;
        g.offsets = offsets;
        Ok(())
    }

    /// The log of one partition.
    pub fn log_mut(&mut self, partition: u32) -> Option<&mut Log> {
        self.partitions.get_mut(partition as usize)
    }

    /// When the segments of the partitions, also of those added later, are rolled.
    pub fn set_segments(&mut self, bytes: Option<u64>, age_ms: Option<i64>) {
        self.segments = (bytes, age_ms);
        for log in &mut self.partitions {
            log.set_segment_max_bytes(bytes.unwrap_or(DEFAULT_SEGMENT_BYTES));
            log.set_segment_max_age(age_ms);
        }
    }

    /// The groups that have joined or committed, in order.
    pub fn group_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.groups.keys().cloned().collect();
        names.sort();
        names
    }

    /// Bytes on disk of the records of every partition.
    pub fn total_bytes(&self) -> io::Result<u64> {
        self.partitions.iter().map(Log::total_bytes).sum()
    }

    /// Records not yet committed by the group, over all partitions.
    pub fn lag(&self, group: &str) -> i64 {
        let offsets = self.groups.get(group).map(|g| g.offsets.as_slice());
        (0..self.partition_count())
            .map(|p| {
                let (start, next) = self.bounds(p).unwrap_or_default();
                (next - offsets.map_or(0, |o| o[p as usize]).max(start)).max(0)
            })
            .sum()
    }

    /// Applies size retention to every partition.
    pub fn retain_bytes(&mut self, max_bytes_per_partition: u64) -> io::Result<usize> {
        self.partitions.iter_mut().map(|log| log.retain_bytes(max_bytes_per_partition)).sum()
    }

    /// Applies age retention to every partition.
    pub fn retain_age(&mut self, now_ms: i64, max_age_ms: i64) -> io::Result<usize> {
        self.partitions.iter_mut().map(|log| log.retain_age(now_ms, max_age_ms)).sum()
    }

    /// Keeps only the latest record of every key, in each partition.
    pub fn compact(&mut self) -> io::Result<()> {
        self.partitions.iter_mut().try_for_each(Log::compact_in_place)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("macbeth-part-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn keyed(key: &str, value: &str) -> Envelope {
        let mut e = Envelope::new("orders", value.as_bytes().to_vec(), 1);
        e.key = Some(key.to_string());
        e
    }

    #[test]
    fn hash_and_names_match_the_dotnet_vectors() {
        assert_eq!(key_hash(""), 0x811c_9dc5);
        assert_eq!(key_hash("a"), 0xe40c_292c);
        assert_eq!(key_hash("foobar"), 0xbf9c_f968);
        for bad in ["", "Orders", "a/b", "..", "a.", ".a", "c:"] {
            assert!(!is_valid_name(bad), "{bad}");
        }
        assert!(is_valid_name("orders.v1-eu_2"));
    }

    #[test]
    fn a_key_stays_on_one_partition_in_order() {
        let mut t = PartitionedTopic::create(temp("order"), 4).unwrap();
        for i in 0..20 {
            t.publish(&keyed("device-7", &i.to_string()), None).unwrap();
        }
        let p = t.partition_of("device-7");
        let values: Vec<String> = t.read(p, 0, 100).unwrap().iter().map(|r| String::from_utf8(r.envelope.payload.clone()).unwrap()).collect();
        assert_eq!(values, (0..20).map(|i| i.to_string()).collect::<Vec<_>>());
        assert!(PartitionedTopic::create(t.dir.clone(), 5).is_err(), "the partition count cannot change");
    }

    #[test]
    fn members_share_partitions_and_old_generations_are_refused() {
        let dir = temp("group");
        let mut t = PartitionedTopic::create(&dir, 4).unwrap();
        for i in 0..40 {
            t.publish(&keyed(&format!("k{i}"), "v"), None).unwrap();
        }
        let first = t.join("billing", "a", 1000, 0).unwrap();
        assert_eq!(first.partitions, vec![0, 1, 2, 3]);
        let second = t.join("billing", "b", 1000, 1).unwrap();
        assert_eq!(second.partitions, vec![2, 3]); // a keeps what it can
        assert!(matches!(t.poll("billing", "a", first.generation, 100, 2), Err(GroupError::Rebalance)));
        let a = t.heartbeat("billing", "a", 2).unwrap();
        assert_eq!(a.partitions, vec![0, 1]);
        let records = t.poll("billing", "a", a.generation, 100, 3).unwrap();
        assert!(records.iter().all(|(p, _)| a.partitions.contains(p)));
        assert!(matches!(t.commit("billing", "a", a.generation, 2, 1, 3), Err(GroupError::NotAssigned)));
        for p in [0u32, 1] {
            let end = t.next_offset(p).unwrap();
            t.commit("billing", "a", a.generation, p, end, 4).unwrap();
        }
        // b stops sending heartbeats: a gets its partitions.
        let alone = t.heartbeat("billing", "a", 900).and_then(|_| t.heartbeat("billing", "a", 1500)).unwrap();
        assert_eq!(alone.partitions, vec![0, 1, 2, 3]);
        assert!(matches!(t.commit("billing", "b", second.generation, 2, 1, 1500), Err(GroupError::Rebalance)));
        drop(t);
        let t = PartitionedTopic::open(&dir).unwrap();
        let committed = t.next_offset(0).unwrap() + t.next_offset(1).unwrap();
        assert_eq!(t.lag("billing"), 40 - committed, "commits survive a restart");
    }

    #[test]
    fn a_retried_sequence_is_not_appended_twice_also_after_a_restart() {
        let dir = temp("producer");
        let mut t = PartitionedTopic::create(&dir, 2).unwrap();
        let stored = t.publish(&keyed("k", "1"), Some(("p1", 1))).unwrap();
        let Published::Stored { partition, offset } = stored else { panic!("{stored:?}") };
        assert_eq!(t.publish(&keyed("k", "1"), Some(("p1", 1))).unwrap(), Published::Duplicate { partition, offset });
        drop(t);
        // A line whose record never reached the log must not hide the retry.
        let mut journal = OpenOptions::new().append(true).open(dir.join("producers.journal")).unwrap();
        writeln!(journal, "S p1 2 {partition} {}", offset + 1).unwrap();
        drop(journal);
        let mut t = PartitionedTopic::open(&dir).unwrap();
        assert_eq!(t.publish(&keyed("k", "1"), Some(("p1", 1))).unwrap(), Published::Duplicate { partition, offset });
        assert_eq!(t.publish(&keyed("k", "2"), Some(("p1", 2))).unwrap(), Published::Stored { partition, offset: offset + 1 });
        assert_eq!(t.read(partition, 0, 10).unwrap().len(), 2);
    }

    #[test]
    fn rebalancing_is_sticky_and_partitions_can_be_added() {
        let dir = std::env::temp_dir().join(format!("macbeth-sticky-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut topic = PartitionedTopic::create(&dir, 6).unwrap();
        let held = |t: &mut PartitionedTopic, m: &str| t.heartbeat("g", m, 0).unwrap().partitions;
        topic.join("g", "a", 1000, 0).unwrap();
        topic.join("g", "b", 1000, 0).unwrap();
        let (a, b) = (held(&mut topic, "a"), held(&mut topic, "b"));
        assert_eq!((a.len(), b.len()), (3, 3));
        topic.join("g", "c", 1000, 0).unwrap();
        let (a2, b2, c) = (held(&mut topic, "a"), held(&mut topic, "b"), held(&mut topic, "c"));
        assert_eq!((a2.len(), b2.len(), c.len()), (2, 2, 2));
        assert!(a2.iter().all(|p| a.contains(p)) && b2.iter().all(|p| b.contains(p)), "nobody gets a new one needlessly");
        topic.leave("g", "c");
        assert!(a2.iter().all(|p| held(&mut topic, "a").contains(p)), "what one had, it keeps");

        let generation = topic.heartbeat("g", "a", 0).unwrap().generation;
        assert_eq!(topic.grow(8).unwrap(), 8);
        assert!(topic.grow(4).is_err());
        assert!(matches!(topic.poll("g", "a", generation, 10, 0), Err(GroupError::Rebalance)));
        assert_eq!((held(&mut topic, "a").len(), held(&mut topic, "b").len()), (4, 4));
        drop(topic);
        assert_eq!(PartitionedTopic::open(&dir).unwrap().partition_count(), 8);
        fs::remove_dir_all(&dir).unwrap();
    }
}
