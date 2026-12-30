//! Raft consensus: leader election and log replication, without I/O of its own besides the `Storage` trait.
//! Time and incoming messages are passed in, messages to send come out, so the whole algorithm can be run in a
//! simulated network. Same rules and same wire format as the .NET `RaftNode`, so nodes of both can form one cluster.
//!
//! A node asks for a pre-vote before it starts an election, so one that was cut off does not disturb the others.
//!
//! Snapshots: the owner may drop the head of the log once it has saved its state (`compact`). A follower that needs
//! dropped entries gets that state instead, in chunks (`Snapshot`/`Snapshotted`); what a chunk holds is the owner's
//! business. Not implemented: membership changes (the node list is fixed).

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub term: u64,
    /// Opaque text without line breaks. Empty for the entry a new leader adds (it changes nothing).
    pub data: String,
}

/// What must survive a crash. Every method that changes something returns only once it is on disk.
pub trait Storage {
    fn term(&self) -> u64;
    fn voted_for(&self) -> Option<&str>;
    fn set_state(&mut self, term: u64, voted_for: Option<&str>) -> io::Result<()>;
    /// Index of the last entry; entries are numbered from 1.
    fn last_index(&self) -> u64;
    /// Entries up to here have been dropped (0: none). `term_at` still answers for this one.
    fn base_index(&self) -> u64;
    /// Drops the entries up to `index`, which must be in the log. The others stay.
    fn compact(&mut self, index: u64) -> io::Result<()>;
    /// Drops everything: the log now starts after `index`, whose term is `term`.
    fn reset(&mut self, index: u64, term: u64) -> io::Result<()>;
    /// Room taken by the entries kept, about.
    fn size_bytes(&self) -> u64;
    /// Term of the entry at `index`, 0 for index 0.
    fn term_at(&self, index: u64) -> u64;
    fn entries(&self, from: u64, max: usize) -> io::Result<Vec<Entry>>;
    fn append(&mut self, entries: &[Entry]) -> io::Result<()>;
    /// Drops the entry at `index` and everything after it.
    fn truncate_from(&mut self, index: u64) -> io::Result<()>;
}

#[derive(Debug, Default, Clone)]
pub struct MemoryStorage {
    term: u64,
    voted_for: Option<String>,
    log: Vec<Entry>,
    base: u64,
    base_term: u64,
}

impl Storage for MemoryStorage {
    fn term(&self) -> u64 {
        self.term
    }
    fn voted_for(&self) -> Option<&str> {
        self.voted_for.as_deref()
    }
    fn set_state(&mut self, term: u64, voted_for: Option<&str>) -> io::Result<()> {
        self.term = term;
        self.voted_for = voted_for.map(str::to_owned);
        Ok(())
    }
    fn last_index(&self) -> u64 {
        self.base + self.log.len() as u64
    }
    fn base_index(&self) -> u64 {
        self.base
    }
    fn compact(&mut self, index: u64) -> io::Result<()> {
        if index > self.base && index <= self.last_index() {
            let term = self.term_at(index);
            self.log.drain(..(index - self.base) as usize);
            (self.base, self.base_term) = (index, term);
        }
        Ok(())
    }
    fn reset(&mut self, index: u64, term: u64) -> io::Result<()> {
        self.log.clear();
        (self.base, self.base_term) = (index, term);
        Ok(())
    }
    fn size_bytes(&self) -> u64 {
        self.log.iter().map(|e| e.data.len() as u64).sum()
    }
    fn term_at(&self, index: u64) -> u64 {
        if index == self.base {
            self.base_term
        } else if index < self.base {
            0
        } else {
            self.log.get((index - self.base) as usize - 1).map_or(0, |e| e.term)
        }
    }
    fn entries(&self, from: u64, max: usize) -> io::Result<Vec<Entry>> {
        Ok(self.log.iter().skip(from.saturating_sub(self.base + 1) as usize).take(max).cloned().collect())
    }
    fn append(&mut self, entries: &[Entry]) -> io::Result<()> {
        self.log.extend_from_slice(entries);
        Ok(())
    }
    fn truncate_from(&mut self, index: u64) -> io::Result<()> {
        self.log.truncate(index.saturating_sub(self.base + 1) as usize);
        Ok(())
    }
}

/// `raft.state` (term and vote, replaced atomically) and `raft.log` (one `term data` line per entry, after a
/// `B index term` line when the head has been dropped).
/// Only the term and the position of each entry are kept in memory.
pub struct FileStorage {
    dir: PathBuf,
    term: u64,
    voted_for: Option<String>,
    log: File,
    /// (term, position in the file) of each entry.
    index: Vec<(u64, u64)>,
    end: u64,
    base: u64,
    base_term: u64,
}

impl FileStorage {
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let (mut term, mut voted_for) = (0, None);
        if let Ok(text) = fs::read_to_string(dir.join("raft.state")) {
            let mut words = text.split_whitespace();
            term = words.next().and_then(|w| w.parse().ok()).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad raft.state"))?;
            voted_for = words.next().map(str::to_owned);
        }
        let log = OpenOptions::new().create(true).read(true).write(true).truncate(false).open(dir.join("raft.log"))?;
        let mut index = Vec::new();
        let mut end = 0u64;
        let (mut base, mut base_term) = (0, 0);
        let mut reader = BufReader::new(&log);
        let mut line = Vec::new();
        loop {
            line.clear();
            let read = reader.read_until(b'\n', &mut line)?;
            // A line without its newline was cut by a crash.
            if read == 0 || line.last() != Some(&b'\n') {
                break;
            }
            if end == 0 && line.starts_with(b"B ") {
                let header = std::str::from_utf8(&line).unwrap_or("");
                let mut words = header.split_whitespace().skip(1).map(str::parse::<u64>);
                let (Some(Ok(i)), Some(Ok(t))) = (words.next(), words.next()) else {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "bad raft.log"));
                };
                (base, base_term) = (i, t);
                end += read as u64;
                continue;
            }
            let Some(entry_term) = std::str::from_utf8(&line).ok().and_then(|l| l.split(' ').next()).and_then(|t| t.parse().ok()) else { break };
            index.push((entry_term, end));
            end += read as u64;
        }
        log.set_len(end)?;
        Ok(Self { dir, term, voted_for, log, index, end, base, base_term })
    }

    /// Replaces `raft.log` with a header and the entries from position `keep` of the index, atomically.
    fn rewrite(&mut self, base: u64, base_term: u64, keep: usize) -> io::Result<()> {
        let header = format!("B {base} {base_term}\n");
        let from = self.index.get(keep).map_or(self.end, |e| e.1);
        let tmp = self.dir.join("raft.log.tmp");
        {
            let mut out = File::create(&tmp)?;
            out.write_all(header.as_bytes())?;
            let mut file = &self.log;
            file.seek(SeekFrom::Start(from))?;
            io::copy(&mut file.take(self.end - from), &mut out)?;
            out.sync_all()?;
        }
        let path = self.dir.join("raft.log");
        // Windows does not replace a file that is open: let go of it first.
        self.log = File::open(&tmp)?;
        fs::rename(&tmp, &path)?;
        self.log = OpenOptions::new().read(true).write(true).open(&path)?;
        let shift = |position: u64| position - from + header.len() as u64;
        self.index = self.index.get(keep..).unwrap_or_default().iter().map(|&(t, p)| (t, shift(p))).collect();
        self.end = shift(self.end);
        (self.base, self.base_term) = (base, base_term);
        Ok(())
    }
}

impl Storage for FileStorage {
    fn term(&self) -> u64 {
        self.term
    }
    fn voted_for(&self) -> Option<&str> {
        self.voted_for.as_deref()
    }
    fn set_state(&mut self, term: u64, voted_for: Option<&str>) -> io::Result<()> {
        let tmp = self.dir.join("raft.state.tmp");
        {
            let mut f = File::create(&tmp)?;
            writeln!(f, "{term} {}", voted_for.unwrap_or(""))?;
            f.sync_all()?;
        }
        fs::rename(&tmp, self.dir.join("raft.state"))?;
        self.term = term;
        self.voted_for = voted_for.map(str::to_owned);
        Ok(())
    }
    fn last_index(&self) -> u64 {
        self.base + self.index.len() as u64
    }
    fn base_index(&self) -> u64 {
        self.base
    }
    fn compact(&mut self, index: u64) -> io::Result<()> {
        if index > self.base && index <= self.last_index() {
            let term = self.term_at(index);
            self.rewrite(index, term, (index - self.base) as usize)?;
        }
        Ok(())
    }
    fn reset(&mut self, index: u64, term: u64) -> io::Result<()> {
        let all = self.index.len();
        self.rewrite(index, term, all)
    }
    fn size_bytes(&self) -> u64 {
        self.end
    }
    fn term_at(&self, index: u64) -> u64 {
        if index == self.base {
            self.base_term
        } else if index < self.base {
            0
        } else {
            self.index.get((index - self.base) as usize - 1).map_or(0, |e| e.0)
        }
    }
    fn entries(&self, from: u64, max: usize) -> io::Result<Vec<Entry>> {
        if from <= self.base {
            return Ok(Vec::new());
        }
        let Some(&(_, start)) = self.index.get((from - self.base - 1) as usize) else { return Ok(Vec::new()) };
        let mut file = &self.log;
        file.seek(SeekFrom::Start(start))?;
        let mut out = Vec::new();
        for line in BufReader::new(file.take(self.end - start)).lines().take(max) {
            let line = line?;
            let (term, data) = line.split_once(' ').unwrap_or((&line, ""));
            out.push(Entry { term: term.parse().map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad raft.log"))?, data: data.to_owned() });
        }
        Ok(out)
    }
    fn append(&mut self, entries: &[Entry]) -> io::Result<()> {
        let mut text = String::new();
        let mut positions = Vec::new();
        for e in entries {
            positions.push((e.term, self.end + text.len() as u64));
            text.push_str(&format!("{} {}\n", e.term, e.data));
        }
        self.log.seek(SeekFrom::Start(self.end))?;
        self.log.write_all(text.as_bytes())?;
        self.log.sync_data()?;
        self.end += text.len() as u64;
        self.index.extend(positions);
        Ok(())
    }
    fn truncate_from(&mut self, index: u64) -> io::Result<()> {
        let keep = index.saturating_sub(self.base + 1) as usize;
        if let Some(&(_, position)) = self.index.get(keep) {
            self.log.set_len(position)?;
            self.log.sync_data()?;
            self.index.truncate(keep);
            self.end = position;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// With `pre`, only asks whether the vote for `term` would be given: nothing changes on either side.
    RequestVote { term: u64, last_index: u64, last_term: u64, pre: bool },
    Vote { term: u64, granted: bool, pre: bool },
    Append { term: u64, prev_index: u64, prev_term: u64, commit: u64, entries: Vec<Entry> },
    /// On success `index` is the last entry now matching the leader; on failure the follower's last index.
    Appended { term: u64, success: bool, index: u64 },
    /// A chunk of the state up to `index`. `at` numbers the state lines before these; `done` marks the last chunk.
    /// As it leaves the core, `have` holds what the follower said it has; the owner fills the rest before sending.
    Snapshot { term: u64, index: u64, last_term: u64, at: u64, done: bool, have: String, lines: Vec<String> },
    /// What the follower has so far: the next chunk starts from there.
    Snapshotted { term: u64, index: u64, have: String },
    /// The leader of `term` hands over: the node starts an election at once.
    TimeoutNow { term: u64 },
    /// A vote request of a node the leader handed over to: given although a leader was just heard.
    TransferVote { term: u64, last_index: u64, last_term: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Copy)]
pub struct Timing {
    pub election_min_ms: u64,
    pub election_max_ms: u64,
    pub heartbeat_ms: u64,
}

impl Default for Timing {
    fn default() -> Self {
        Self { election_min_ms: 600, election_max_ms: 1200, heartbeat_ms: 100 }
    }
}

/// Most entries sent in one message.
pub const BATCH: usize = 512;
/// Data of one message, beyond the first entry.
const BATCH_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
struct Peer {
    next: u64,
    matched: u64,
    /// Entries are on their way: more are sent with the reply, or again at the next heartbeat.
    waiting: bool,
    heard_ms: u64,
    /// What the follower last said it has of the snapshot.
    have: String,
}

/// A snapshot chunk received by a follower, for its owner to take in.
#[derive(Debug, Clone)]
pub struct Chunk {
    pub from: String,
    pub index: u64,
    pub last_term: u64,
    pub at: u64,
    pub done: bool,
    pub lines: Vec<String>,
}

pub type Outbox = Vec<(String, Message)>;

/// The voters an entry names: `CF <node,node,...> [<node>=<address> ...]`. None for any other entry.
pub fn config_members(data: &str) -> Option<Vec<String>> {
    let rest = data.strip_prefix("CF ")?;
    let mut members: Vec<String> = rest.split(' ').next()?.split(',').filter(|m| !m.is_empty()).map(str::to_owned).collect();
    members.sort();
    Some(members)
}

pub struct Raft<S: Storage> {
    id: String,
    /// The other voters now.
    peers: Vec<String>,
    /// Voters at the start: the nodes given to `new`, and this one unless it is joining.
    initial: Vec<String>,
    /// The configuration entry in force where the log starts, saved by the owner with its snapshots.
    base_config: Option<String>,
    /// Configuration entries of the log: (index, data). The last one counts, committed or not.
    configs: Vec<(u64, String)>,
    /// Nodes the leader fills before it gives them a vote.
    learners: Vec<String>,
    pub storage: S,
    timing: Timing,
    role: Role,
    leader: Option<String>,
    commit: u64,
    applied: u64,
    votes: HashSet<String>,
    /// The votes being collected are pre-votes for the next term.
    pre_voting: bool,
    followers: HashMap<String, Peer>,
    election_at: u64,
    heartbeat_at: u64,
    leader_heard_ms: Option<u64>,
    random: u64,
    chunk: Option<Chunk>,
}

impl<S: Storage> Raft<S> {
    /// `peers` are the other nodes. `seed` varies the election timeouts.
    pub fn new(id: &str, peers: &[String], storage: S, timing: Timing, seed: u64, now_ms: u64) -> Self {
        let mut initial = peers.to_vec();
        initial.push(id.to_string());
        initial.sort();
        let mut node = Self {
            id: id.to_string(),
            peers: peers.to_vec(),
            initial,
            base_config: None,
            configs: Vec::new(),
            learners: Vec::new(),
            storage,
            timing,
            role: Role::Follower,
            leader: None,
            commit: 0,
            applied: 0,
            chunk: None,
            votes: HashSet::new(),
            pre_voting: false,
            followers: HashMap::new(),
            election_at: 0,
            heartbeat_at: 0,
            leader_heard_ms: None,
            random: seed | 1,
        };
        node.reset_election(now_ms);
        // What was dropped from the log had been applied.
        (node.commit, node.applied) = (node.storage.base_index(), node.storage.base_index());
        node.scan_configs();
        node
    }

    /// This node is being added to a running cluster: it has no vote until an entry of the log gives it one.
    pub fn join(&mut self) {
        let id = self.id.clone();
        self.initial.retain(|m| *m != id);
        self.refresh();
    }

    fn scan_configs(&mut self) {
        let mut from = self.storage.base_index() + 1;
        // A log that cannot be read fails at its first use anyway.
        while let Ok(entries) = self.storage.entries(from, 1024) {
            if entries.is_empty() {
                break;
            }
            for (i, entry) in entries.iter().enumerate() {
                if entry.data.starts_with("CF ") {
                    self.configs.push((from + i as u64, entry.data.clone()));
                }
            }
            from += entries.len() as u64;
        }
        self.refresh();
    }

    /// The configuration entry in force at `index`, when the voters are no longer those of the start.
    pub fn config_at(&self, index: u64) -> Option<&str> {
        self.configs.iter().rev().find(|(at, _)| *at <= index).map(|(_, data)| data.as_str()).or(self.base_config.as_deref())
    }

    /// The configuration in force now.
    pub fn config(&self) -> Option<&str> {
        self.config_at(u64::MAX)
    }

    /// The owner loaded a snapshot, or saved one: this was the configuration there.
    pub fn set_base_config(&mut self, data: Option<String>) {
        self.base_config = data;
        self.refresh();
    }

    /// The voters, sorted.
    pub fn members(&self) -> Vec<String> {
        self.config().and_then(config_members).unwrap_or_else(|| self.initial.clone())
    }

    fn is_member(&self) -> bool {
        self.peers.len() < self.members().len()
    }

    /// Brings the peers, and on a leader its followers, in line with the configuration.
    fn refresh(&mut self) {
        let id = self.id.clone();
        self.peers = self.members().into_iter().filter(|m| *m != id).collect();
        let peers = &self.peers;
        self.learners.retain(|l| !peers.contains(l));
        if self.role == Role::Leader {
            let next = self.storage.last_index() + 1;
            let heard_ms = self.followers.values().map(|p| p.heard_ms).max().unwrap_or(0);
            let wanted: Vec<String> = self.peers.iter().chain(&self.learners).cloned().collect();
            self.followers.retain(|name, _| wanted.contains(name));
            for name in wanted {
                self.followers.entry(name).or_insert_with(|| Peer { next, heard_ms, ..Peer::default() });
            }
        }
    }

    /// Leader: starts filling a node that is not a voter yet.
    pub fn add_learner(&mut self, id: &str) -> io::Result<Outbox> {
        let mut out = Vec::new();
        if self.role == Role::Leader && id != self.id && !self.peers.iter().any(|p| p == id) {
            if !self.learners.iter().any(|l| l == id) {
                self.learners.push(id.to_string());
                self.refresh();
            }
            self.send_to(id, &mut out)?;
        }
        Ok(out)
    }

    pub fn remove_learner(&mut self, id: &str) {
        self.learners.retain(|l| l != id);
        self.refresh();
    }

    /// Leader: how far a voter or learner has the log.
    pub fn matched(&self, id: &str) -> Option<u64> {
        self.followers.get(id).map(|p| p.matched)
    }

    /// Changes the voters: `data` is a configuration entry that adds or removes one node. Returns its index, or None
    /// when this node is not the leader or an earlier change is not committed yet.
    pub fn propose_config(&mut self, data: &str) -> io::Result<(Option<u64>, Outbox)> {
        let changed = match config_members(data) {
            Some(new) if !new.is_empty() && !data.contains(['\n', '\r']) => {
                let old = self.members();
                new.iter().filter(|m| !old.contains(m)).count() + old.iter().filter(|m| !new.contains(m)).count()
            }
            _ => return Ok((None, Vec::new())),
        };
        let settled = self.configs.last().is_none_or(|(at, _)| *at <= self.commit) && self.storage.term_at(self.commit) == self.storage.term();
        if self.role != Role::Leader || changed != 1 || !settled {
            return Ok((None, Vec::new()));
        }
        let (first, out) = self.propose_batch(&[data])?;
        Ok((first.map(|(index, _)| index), out))
    }

    /// Leader: hands over to a voter that has the whole log. Nothing happens otherwise.
    pub fn transfer_leadership(&mut self, id: &str) -> Outbox {
        let ready = self.role == Role::Leader
            && self.peers.iter().any(|p| p == id)
            && self.followers.get(id).is_some_and(|p| p.matched == self.storage.last_index());
        if ready {
            vec![(id.to_string(), Message::TimeoutNow { term: self.storage.term() })]
        } else {
            Vec::new()
        }
    }

    /// Appends entries, noting the configurations among them.
    fn append_entries(&mut self, entries: &[Entry]) -> io::Result<()> {
        let first = self.storage.last_index() + 1;
        self.storage.append(entries)?;
        let before = self.configs.len();
        self.configs.extend(entries.iter().enumerate().filter(|(_, e)| e.data.starts_with("CF ")).map(|(i, e)| (first + i as u64, e.data.clone())));
        if self.configs.len() != before {
            self.refresh();
        }
        Ok(())
    }

    /// After a restart: the state up to `index` was loaded from a snapshot.
    pub fn restore_applied(&mut self, index: u64) {
        self.applied = self.applied.max(index);
        self.commit = self.commit.max(index);
    }

    pub fn applied_index(&self) -> u64 {
        self.applied
    }

    /// The chunk received in the last `receive`, if any. Answer with `chunk_taken` or `installed`.
    pub fn take_chunk(&mut self) -> Option<Chunk> {
        self.chunk.take()
    }

    pub fn chunk_taken(&mut self, chunk: &Chunk, have: String) -> Outbox {
        vec![(chunk.from.clone(), Message::Snapshotted { term: self.storage.term(), index: chunk.index, have })]
    }

    /// The owner has taken the whole state up to `chunk.index` and saved it.
    pub fn installed(&mut self, chunk: &Chunk) -> io::Result<Outbox> {
        if self.storage.last_index() >= chunk.index && self.storage.term_at(chunk.index) == chunk.last_term {
            self.storage.compact(chunk.index)?;
            self.configs.retain(|(at, _)| *at > chunk.index);
        } else {
            self.storage.reset(chunk.index, chunk.last_term)?;
            self.configs.clear();
        }
        self.refresh();
        self.restore_applied(chunk.index);
        Ok(vec![(chunk.from.clone(), Message::Appended { term: self.storage.term(), success: true, index: chunk.index })])
    }

    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn role(&self) -> Role {
        self.role
    }
    pub fn term(&self) -> u64 {
        self.storage.term()
    }
    /// The leader of the current term, when known.
    pub fn leader(&self) -> Option<&str> {
        self.leader.as_deref()
    }
    pub fn commit_index(&self) -> u64 {
        self.commit
    }

    fn majority(&self) -> usize {
        self.members().len() / 2 + 1
    }

    /// Itself, when it has a vote, and the voters among the followers for which `test` holds.
    fn voters_where(&self, test: impl Fn(&Peer) -> bool) -> usize {
        usize::from(self.is_member()) + self.peers.iter().filter(|p| self.followers.get(*p).is_some_and(&test)).count()
    }

    fn reset_election(&mut self, now_ms: u64) {
        // xorshift: enough to keep two nodes from timing out together again and again.
        self.random ^= self.random << 13;
        self.random ^= self.random >> 7;
        self.random ^= self.random << 17;
        let span = self.timing.election_max_ms.saturating_sub(self.timing.election_min_ms) + 1;
        self.election_at = now_ms + self.timing.election_min_ms + self.random % span;
    }

    fn step_down(&mut self, term: u64) -> io::Result<()> {
        if term > self.storage.term() {
            self.storage.set_state(term, None)?;
            self.leader = None;
        }
        self.role = Role::Follower;
        Ok(())
    }

    /// Call often (more often than the heartbeat interval).
    pub fn tick(&mut self, now_ms: u64) -> io::Result<Outbox> {
        let mut out = Vec::new();
        if self.role == Role::Leader {
            // A leader that no longer reaches a majority stops acting as one.
            let reachable = self.voters_where(|p| now_ms.saturating_sub(p.heard_ms) < self.timing.election_max_ms);
            if reachable < self.majority() {
                self.role = Role::Follower;
                self.leader = None;
                self.reset_election(now_ms);
            } else if now_ms >= self.heartbeat_at {
                self.heartbeat_at = now_ms + self.timing.heartbeat_ms;
                self.followers.values_mut().for_each(|p| p.waiting = false);
                self.replicate(&mut out)?;
            }
        } else if now_ms >= self.election_at && self.is_member() {
            self.role = Role::Candidate;
            self.leader = None;
            self.pre_voting = true;
            self.votes = HashSet::from([self.id.clone()]);
            self.reset_election(now_ms);
            if self.votes.len() >= self.majority() {
                self.elect(now_ms, &mut out)?;
            } else {
                self.ask(self.storage.term() + 1, true, &mut out);
            }
        }
        Ok(out)
    }

    fn ask(&self, term: u64, pre: bool, out: &mut Outbox) {
        let last_index = self.storage.last_index();
        let request = Message::RequestVote { term, last_index, last_term: self.storage.term_at(last_index), pre };
        out.extend(self.peers.iter().map(|p| (p.clone(), request.clone())));
    }

    /// A vote of a term at least as new as this node's: given to the first candidate whose log is not behind.
    fn vote(&mut self, from: &str, term: u64, last_index: u64, last_term: u64, now_ms: u64, out: &mut Outbox) -> io::Result<()> {
        if term > self.storage.term() {
            self.step_down(term)?;
        }
        let mine = (self.storage.term_at(self.storage.last_index()), self.storage.last_index());
        let granted = term == self.storage.term() && self.storage.voted_for().is_none_or(|v| v == from) && (last_term, last_index) >= mine;
        if granted {
            self.storage.set_state(term, Some(from))?;
            self.reset_election(now_ms);
        }
        out.push((from.to_string(), Message::Vote { term: self.storage.term(), granted, pre: false }));
        Ok(())
    }

    /// A majority would vote: start the real election.
    fn elect(&mut self, now_ms: u64, out: &mut Outbox) -> io::Result<()> {
        let term = self.storage.term() + 1;
        let id = self.id.clone();
        self.storage.set_state(term, Some(&id))?;
        self.pre_voting = false;
        self.votes = HashSet::from([id]);
        self.reset_election(now_ms);
        if self.votes.len() >= self.majority() {
            self.lead(now_ms, out)
        } else {
            self.ask(term, false, out);
            Ok(())
        }
    }

    fn lead(&mut self, now_ms: u64, out: &mut Outbox) -> io::Result<()> {
        self.role = Role::Leader;
        self.leader = Some(self.id.clone());
        let next = self.storage.last_index() + 1;
        self.learners.clear();
        self.followers = self.peers.iter().map(|p| (p.clone(), Peer { next, matched: 0, waiting: false, heard_ms: now_ms, have: String::new() })).collect();
        self.heartbeat_at = now_ms + self.timing.heartbeat_ms;
        // Entries of earlier terms are committed only together with one of this term.
        self.storage.append(&[Entry { term: self.storage.term(), data: String::new() }])?;
        self.advance_commit();
        self.replicate(out)
    }

    fn replicate(&mut self, out: &mut Outbox) -> io::Result<()> {
        for peer in self.peers.clone().into_iter().chain(self.learners.clone()) {
            self.send_to(&peer, out)?;
        }
        Ok(())
    }

    fn send_to(&mut self, peer: &str, out: &mut Outbox) -> io::Result<()> {
        let term = self.storage.term();
        let commit = self.commit;
        let Some(state) = self.followers.get_mut(peer) else { return Ok(()) };
        if state.waiting {
            return Ok(());
        }
        let prev_index = state.next - 1;
        if prev_index < self.storage.base_index() {
            // Those entries are gone: the follower gets the state instead.
            state.waiting = true;
            let have = state.have.clone();
            out.push((peer.to_string(), Message::Snapshot { term, index: 0, last_term: 0, at: 0, done: false, have, lines: Vec::new() }));
            return Ok(());
        }
        let mut entries = self.storage.entries(state.next, BATCH)?;
        let mut bytes = 0;
        let fits = entries.iter().take_while(|e| {
            bytes += e.data.len();
            bytes <= BATCH_BYTES
        });
        let keep = fits.count().max(1);
        entries.truncate(keep);
        state.waiting = !entries.is_empty();
        out.push((peer.to_string(), Message::Append { term, prev_index, prev_term: self.storage.term_at(prev_index), commit, entries }));
        Ok(())
    }

    fn advance_commit(&mut self) {
        let term = self.storage.term();
        let mut index = self.storage.last_index();
        while index > self.commit && self.storage.term_at(index) == term {
            if self.voters_where(|p| p.matched >= index) >= self.majority() {
                self.commit = index;
                // A leader that removed itself leaves once the others have that.
                if !self.is_member() && self.configs.last().is_none_or(|(at, _)| *at <= index) {
                    self.role = Role::Follower;
                    self.leader = None;
                }
                return;
            }
            index -= 1;
        }
    }

    /// Adds an entry on the leader. Returns its (index, term), or None when this node is not the leader. It is
    /// committed once `take_committed` gives it back with the same term.
    pub fn propose(&mut self, data: &str) -> io::Result<(Option<(u64, u64)>, Outbox)> {
        if data.is_empty() || data.contains(['\n', '\r']) {
            return Ok((None, Vec::new()));
        }
        let (first, out) = self.propose_batch(&[data])?;
        Ok((first, out))
    }

    /// Adds several entries with one write to disk. Returns the (index, term) of the first; the others follow it.
    /// None when this node is not the leader. No entry may be empty or hold a line break.
    pub fn propose_batch(&mut self, data: &[&str]) -> io::Result<(Option<(u64, u64)>, Outbox)> {
        let mut out = Vec::new();
        if self.role != Role::Leader || data.is_empty() || data.iter().any(|d| d.is_empty() || d.contains(['\n', '\r'])) {
            return Ok((None, out));
        }
        let term = self.storage.term();
        let first = self.storage.last_index() + 1;
        let entries: Vec<Entry> = data.iter().map(|d| Entry { term, data: d.to_string() }).collect();
        self.append_entries(&entries)?;
        self.advance_commit();
        self.replicate(&mut out)?;
        Ok((Some((first, term)), out))
    }

    /// After a restart: entries up to `index` are known to have been committed before.
    pub fn restore_commit(&mut self, index: u64) {
        self.commit = self.commit.max(index.min(self.storage.last_index()));
    }

    /// Entries committed since the last call, in order, with their index.
    pub fn take_committed(&mut self) -> io::Result<Vec<(u64, Entry)>> {
        let mut out = Vec::new();
        while self.applied < self.commit {
            let max = ((self.commit - self.applied) as usize).min(1024);
            for entry in self.storage.entries(self.applied + 1, max)? {
                self.applied += 1;
                out.push((self.applied, entry));
            }
        }
        Ok(out)
    }

    pub fn receive(&mut self, from: &str, message: Message, now_ms: u64) -> io::Result<Outbox> {
        let mut out = Vec::new();
        // Messages of nodes this one does not know yet are heard: a new leader may be one of them.
        let voter = self.peers.iter().any(|p| p == from);
        match message {
            Message::RequestVote { term, last_index, last_term, pre } => {
                // While a leader is being heard, a node that lost contact cannot force an election.
                let led = self.role == Role::Leader
                    || self.leader_heard_ms.is_some_and(|at| now_ms.saturating_sub(at) < self.timing.election_min_ms);
                if led {
                    return Ok(out);
                }
                if pre {
                    let mine = (self.storage.term_at(self.storage.last_index()), self.storage.last_index());
                    let granted = term > self.storage.term() && (last_term, last_index) >= mine;
                    // A refusal carries this node's term, so that an old candidate catches up.
                    let term = if granted { term } else { self.storage.term() };
                    out.push((from.to_string(), Message::Vote { term, granted, pre: true }));
                    return Ok(out);
                }
                self.vote(from, term, last_index, last_term, now_ms, &mut out)?;
            }
            Message::TransferVote { term, last_index, last_term } => self.vote(from, term, last_index, last_term, now_ms, &mut out)?,
            Message::TimeoutNow { term } => {
                if term == self.storage.term() && self.role != Role::Leader && self.is_member() {
                    self.role = Role::Candidate;
                    self.leader = None;
                    self.pre_voting = false;
                    let id = self.id.clone();
                    self.storage.set_state(term + 1, Some(&id))?;
                    self.votes = HashSet::from([id]);
                    self.reset_election(now_ms);
                    if self.votes.len() >= self.majority() {
                        self.lead(now_ms, &mut out)?;
                    } else {
                        let last_index = self.storage.last_index();
                        let request = Message::TransferVote { term: term + 1, last_index, last_term: self.storage.term_at(last_index) };
                        out.extend(self.peers.iter().map(|p| (p.clone(), request.clone())));
                    }
                }
            }
            Message::Vote { term, granted, pre: true } => {
                if !granted && term > self.storage.term() {
                    self.step_down(term)?;
                } else if granted && voter && self.role == Role::Candidate && self.pre_voting && term == self.storage.term() + 1 {
                    self.votes.insert(from.to_string());
                    if self.votes.len() >= self.majority() {
                        self.elect(now_ms, &mut out)?;
                    }
                }
            }
            Message::Vote { term, granted, pre: false } => {
                if term > self.storage.term() {
                    self.step_down(term)?;
                } else if self.role == Role::Candidate && !self.pre_voting && term == self.storage.term() && granted && voter {
                    self.votes.insert(from.to_string());
                    if self.votes.len() >= self.majority() {
                        self.lead(now_ms, &mut out)?;
                    }
                }
            }
            Message::Append { term, prev_index, prev_term, commit, entries } => {
                if term < self.storage.term() {
                    out.push((from.to_string(), Message::Appended { term: self.storage.term(), success: false, index: self.storage.last_index() }));
                    return Ok(out);
                }
                self.step_down(term)?;
                self.leader = Some(from.to_string());
                self.leader_heard_ms = Some(now_ms);
                self.reset_election(now_ms);
                // Entries already dropped here were committed, so they match: skip them.
                let base = self.storage.base_index();
                let (prev_index, prev_term, entries) = if prev_index < base {
                    let skip = ((base - prev_index) as usize).min(entries.len());
                    if skip < (base - prev_index) as usize {
                        out.push((from.to_string(), Message::Appended { term, success: true, index: base }));
                        return Ok(out);
                    }
                    (base, self.storage.term_at(base), entries[skip..].to_vec())
                } else {
                    (prev_index, prev_term, entries)
                };
                let last = self.storage.last_index();
                if prev_index > last || self.storage.term_at(prev_index) != prev_term {
                    let index = last.min(prev_index.saturating_sub(1));
                    out.push((from.to_string(), Message::Appended { term, success: false, index }));
                    return Ok(out);
                }
                // Skip what is already here; drop a conflicting tail; append the rest.
                let mut new = 0;
                while new < entries.len() {
                    let index = prev_index + 1 + new as u64;
                    if index > self.storage.last_index() {
                        break;
                    }
                    if self.storage.term_at(index) != entries[new].term {
                        self.storage.truncate_from(index)?;
                        self.configs.retain(|(at, _)| *at < index);
                        self.refresh();
                        break;
                    }
                    new += 1;
                }
                if new < entries.len() {
                    self.append_entries(&entries[new..])?;
                }
                let matched = prev_index + entries.len() as u64;
                self.commit = self.commit.max(commit.min(matched));
                out.push((from.to_string(), Message::Appended { term, success: true, index: matched }));
            }
            Message::Snapshot { term, index, last_term, at, done, have: _, lines } => {
                if term < self.storage.term() {
                    out.push((from.to_string(), Message::Appended { term: self.storage.term(), success: false, index: self.storage.last_index() }));
                    return Ok(out);
                }
                self.step_down(term)?;
                self.leader = Some(from.to_string());
                self.leader_heard_ms = Some(now_ms);
                self.reset_election(now_ms);
                if index <= self.commit {
                    out.push((from.to_string(), Message::Appended { term, success: true, index }));
                } else {
                    self.chunk = Some(Chunk { from: from.to_string(), index, last_term, at, done, lines });
                }
            }
            Message::Snapshotted { term, have, .. } => {
                if term > self.storage.term() {
                    self.step_down(term)?;
                    self.reset_election(now_ms);
                } else if self.role == Role::Leader && term == self.storage.term() {
                    let Some(peer) = self.followers.get_mut(from) else { return Ok(out) };
                    (peer.heard_ms, peer.waiting, peer.have) = (now_ms, false, have);
                    self.send_to(from, &mut out)?;
                }
            }
            Message::Appended { term, success, index } => {
                if term > self.storage.term() {
                    self.step_down(term)?;
                    self.reset_election(now_ms);
                } else if self.role == Role::Leader && term == self.storage.term() {
                    let last = self.storage.last_index();
                    let Some(peer) = self.followers.get_mut(from) else { return Ok(out) };
                    peer.heard_ms = now_ms;
                    peer.waiting = false;
                    peer.have.clear();
                    if success {
                        peer.matched = peer.matched.max(index.min(last));
                        peer.next = peer.matched + 1;
                        let more = peer.next <= last;
                        let before = self.commit;
                        self.advance_commit();
                        if self.commit > before {
                            self.replicate(&mut out)?; // tell everyone at once
                        } else if more {
                            self.send_to(from, &mut out)?;
                        }
                    } else {
                        // Less than it had before: it lost its disk. Lowering this only delays commits.
                        peer.matched = peer.matched.min(index);
                        peer.next = (index + 1).min(peer.next.saturating_sub(1)).max(peer.matched + 1);
                        self.send_to(from, &mut out)?;
                    }
                }
            }
        }
        Ok(out)
    }
}

/// Wire format, one line per message, followed for `A` by one line per entry:
///   `V <term> <last index> <last term>`, `v <term> <0|1>` (`P` and `p` for a pre-vote),
///   `A <term> <prev index> <prev term> <commit> <entries>` then `<term> <data>`, `a <term> <0|1> <index>`,
///   `S <term> <index> <last term> <at> <0|1> <lines>` then the lines, `s <term> <index> <have|->`
pub fn encode(message: &Message) -> String {
    match message {
        Message::RequestVote { term, last_index, last_term, pre } => format!("{} {term} {last_index} {last_term}\n", if *pre { 'P' } else { 'V' }),
        Message::Vote { term, granted, pre } => format!("{} {term} {}\n", if *pre { 'p' } else { 'v' }, u8::from(*granted)),
        Message::Append { term, prev_index, prev_term, commit, entries } => {
            let mut out = format!("A {term} {prev_index} {prev_term} {commit} {}\n", entries.len());
            for e in entries {
                out.push_str(&format!("{} {}\n", e.term, e.data));
            }
            out
        }
        Message::Appended { term, success, index } => format!("a {term} {} {index}\n", u8::from(*success)),
        Message::Snapshot { term, index, last_term, at, done, have: _, lines } => {
            let mut out = format!("S {term} {index} {last_term} {at} {} {}\n", u8::from(*done), lines.len());
            for line in lines {
                out.push_str(line);
                out.push('\n');
            }
            out
        }
        Message::Snapshotted { term, index, have } => format!("s {term} {index} {}\n", if have.is_empty() { "-" } else { have }),
        Message::TimeoutNow { term } => format!("N {term}\n"),
        Message::TransferVote { term, last_index, last_term } => format!("T {term} {last_index} {last_term}\n"),
    }
}

/// Reads one message; `next_line` gives lines without their newline.
pub fn decode(mut next_line: impl FnMut() -> io::Result<String>) -> io::Result<Message> {
    let bad = || io::Error::new(io::ErrorKind::InvalidData, "bad cluster message");
    let line = next_line()?;
    let words: Vec<&str> = line.split(' ').collect();
    let number = |i: usize| words.get(i).and_then(|w| w.parse::<u64>().ok()).ok_or_else(bad);
    match (words[0], words.len()) {
        ("V" | "P", 4) => Ok(Message::RequestVote { term: number(1)?, last_index: number(2)?, last_term: number(3)?, pre: words[0] == "P" }),
        ("v" | "p", 3) => Ok(Message::Vote { term: number(1)?, granted: number(2)? == 1, pre: words[0] == "p" }),
        ("N", 2) => Ok(Message::TimeoutNow { term: number(1)? }),
        ("T", 4) => Ok(Message::TransferVote { term: number(1)?, last_index: number(2)?, last_term: number(3)? }),
        ("a", 4) => Ok(Message::Appended { term: number(1)?, success: number(2)? == 1, index: number(3)? }),
        ("s", 4) => Ok(Message::Snapshotted { term: number(1)?, index: number(2)?, have: if words[3] == "-" { String::new() } else { words[3].to_string() } }),
        ("S", 7) => {
            let count = number(6)? as usize;
            if count > BATCH {
                return Err(bad());
            }
            let lines = (0..count).map(|_| next_line()).collect::<io::Result<Vec<_>>>()?;
            Ok(Message::Snapshot { term: number(1)?, index: number(2)?, last_term: number(3)?, at: number(4)?, done: number(5)? == 1, have: String::new(), lines })
        }
        ("A", 6) => {
            let count = number(5)? as usize;
            if count > BATCH {
                return Err(bad());
            }
            let mut entries = Vec::with_capacity(count);
            for _ in 0..count {
                let line = next_line()?;
                let (term, data) = line.split_once(' ').unwrap_or((&line, ""));
                entries.push(Entry { term: term.parse().map_err(|_| bad())?, data: data.to_string() });
            }
            Ok(Message::Append { term: number(1)?, prev_index: number(2)?, prev_term: number(3)?, commit: number(4)?, entries })
        }
        _ => Err(bad()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A cluster in a simulated network that loses, delays and reorders messages, with partitions and crashes.
    struct Sim {
        ids: Vec<String>,
        nodes: Vec<Option<Raft<MemoryStorage>>>,
        disks: Vec<MemoryStorage>,
        applied: Vec<Vec<Entry>>,
        /// What each node saved as its snapshot, and the chunks it is taking in.
        saved: Vec<Vec<Entry>>,
        staged: Vec<Vec<Entry>>,
        installs: usize,
        /// Chance in 100, at each step and node, of saving a snapshot and dropping the log before it.
        compaction: u64,
        /// Every entry any node has applied, by position: no node may ever disagree with it.
        committed: Vec<Entry>,
        leaders: HashMap<u64, String>,
        network: Vec<(u64, usize, usize, Message)>,
        cut: Vec<bool>,
        now: u64,
        random: u64,
        /// The first this many nodes are the voters at the start; the others may be added.
        voters: usize,
        changes: usize,
    }

    fn last_config(entries: &[Entry]) -> Option<String> {
        entries.iter().rev().find(|e| e.data.starts_with("CF ")).map(|e| e.data.clone())
    }

    impl Sim {
        fn new(size: usize, seed: u64) -> Self {
            Self::growing(size, size, seed)
        }

        fn growing(size: usize, voters: usize, seed: u64) -> Self {
            let ids: Vec<String> = (0..size).map(|i| format!("n{i}")).collect();
            let mut sim = Sim {
                ids,
                nodes: (0..size).map(|_| None).collect(),
                disks: vec![MemoryStorage::default(); size],
                applied: vec![Vec::new(); size],
                saved: vec![Vec::new(); size],
                staged: vec![Vec::new(); size],
                installs: 0,
                compaction: 0,
                committed: Vec::new(),
                leaders: HashMap::new(),
                network: Vec::new(),
                cut: vec![false; size],
                now: 0,
                random: seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1,
                voters,
                changes: 0,
            };
            (0..size).for_each(|i| sim.start(i));
            sim
        }

        fn roll(&mut self, limit: u64) -> u64 {
            self.random ^= self.random << 13;
            self.random ^= self.random >> 7;
            self.random ^= self.random << 17;
            self.random % limit
        }

        fn start(&mut self, i: usize) {
            let peers: Vec<String> = self.ids[..self.voters].iter().filter(|id| **id != self.ids[i]).cloned().collect();
            let seed = self.roll(u64::MAX);
            let mut node = Raft::new(&self.ids[i], &peers, self.disks[i].clone(), Timing::default(), seed, self.now);
            if i >= self.voters {
                node.join();
            }
            node.set_base_config(last_config(&self.saved[i]));
            self.nodes[i] = Some(node);
            self.applied[i] = self.saved[i].clone();
            self.staged[i].clear();
            self.nodes[i].as_mut().unwrap().restore_applied(self.saved[i].len() as u64);
        }

        fn crash(&mut self, i: usize) {
            if let Some(node) = self.nodes[i].take() {
                self.disks[i] = node.storage;
            }
        }

        fn post(&mut self, from: usize, out: Outbox, loss: u64) {
            for (to, mut message) in out {
                // The owner fills a snapshot chunk: here the state is the list of applied entries, sent 3 at a time.
                if let Message::Snapshot { index, last_term, at, done, have, lines, .. } = &mut message {
                    let state = &self.saved[from];
                    *index = state.len() as u64;
                    *last_term = state.last().map_or(0, |e| e.term);
                    let start = have.split_once(':').filter(|(i, _)| i.parse() == Ok(*index)).and_then(|(_, n)| n.parse().ok()).unwrap_or(0).min(state.len());
                    *at = start as u64;
                    *lines = state[start..].iter().take(3).map(|e| format!("{} {}", e.term, e.data)).collect();
                    *done = start + lines.len() == state.len();
                }
                let to = self.ids.iter().position(|id| *id == to).unwrap();
                if self.roll(100) >= loss {
                    let due = self.now + 1 + self.roll(40);
                    self.network.push((due, from, to, message));
                }
            }
        }

        /// Asks whoever leads to hand over to the node.
        fn hand_over(&mut self, to: usize, loss: u64) {
            let name = self.ids[to].clone();
            for i in 0..self.nodes.len() {
                if let Some(node) = self.nodes[i].as_mut() {
                    let out = node.transfer_leadership(&name);
                    self.post(i, out, loss);
                }
            }
        }

        fn step(&mut self, loss: u64) {
            self.now += 10;
            for i in 0..self.nodes.len() {
                if let Some(node) = self.nodes[i].as_mut() {
                    let out = node.tick(self.now).unwrap();
                    self.post(i, out, loss);
                }
            }
            let mut due = Vec::new();
            let now = self.now;
            self.network.retain(|m| {
                if m.0 <= now {
                    due.push(m.clone());
                    false
                } else {
                    true
                }
            });
            due.sort_by_key(|m| m.0);
            for (_, from, to, message) in due {
                if self.cut[from] != self.cut[to] {
                    continue;
                }
                let id = self.ids[from].clone();
                if let Some(node) = self.nodes[to].as_mut() {
                    if matches!(message, Message::Append { .. }) {
                        self.staged[to].clear();
                    }
                    let mut out = node.receive(&id, message, self.now).unwrap();
                    if let Some(chunk) = node.take_chunk() {
                        if chunk.at as usize == self.staged[to].len() {
                            self.staged[to].extend(chunk.lines.iter().map(|l| {
                                let (term, data) = l.split_once(' ').unwrap();
                                Entry { term: term.parse().unwrap(), data: data.to_string() }
                            }));
                        }
                        if chunk.done && self.staged[to].len() as u64 == chunk.index {
                            self.applied[to] = std::mem::take(&mut self.staged[to]);
                            self.saved[to] = self.applied[to].clone();
                            self.installs += 1;
                            node.set_base_config(last_config(&self.saved[to]));
                            out.extend(node.installed(&chunk).unwrap());
                        } else {
                            out.extend(node.chunk_taken(&chunk, format!("{}:{}", chunk.index, self.staged[to].len())));
                        }
                    }
                    self.post(to, out, loss);
                }
            }
            self.check();
        }

        fn check(&mut self) {
            for i in 0..self.nodes.len() {
                let Some(node) = self.nodes[i].as_mut() else { continue };
                if node.role() == Role::Leader {
                    let known = self.leaders.entry(node.term()).or_insert_with(|| node.id().to_string());
                    assert_eq!(known, node.id(), "two leaders in term {}", node.term());
                }
                for (index, entry) in node.take_committed().unwrap() {
                    assert_eq!(index as usize, self.applied[i].len() + 1, "applied in order, nothing skipped");
                    match self.committed.get(index as usize - 1) {
                        Some(agreed) => assert_eq!(*agreed, entry, "node {i} disagrees on committed entry {index}"),
                        None => self.committed.push(entry.clone()),
                    }
                    self.applied[i].push(entry);
                }
                assert_eq!(self.applied[i], self.committed[..self.applied[i].len()], "node {i} holds another state");
                if self.compaction > 0 && self.roll(100) < self.compaction && self.applied[i].len() > self.saved[i].len() {
                    self.saved[i] = self.applied[i].clone();
                    let node = self.nodes[i].as_mut().unwrap();
                    let keep = self.saved[i].len().saturating_sub(2) as u64;
                    node.storage.compact(keep).unwrap();
                    node.set_base_config(last_config(&self.saved[i]));
                }
            }
        }

        /// Asks the leader to add the node (filling it first) or, when it is a voter, to remove it.
        fn change(&mut self, target: usize, loss: u64) {
            let name = self.ids[target].clone();
            for i in 0..self.nodes.len() {
                let Some(node) = self.nodes[i].as_mut() else { continue };
                if node.role() != Role::Leader {
                    continue;
                }
                let mut members = node.members();
                let mut out = Vec::new();
                if let Some(at) = members.iter().position(|m| *m == name) {
                    if members.len() <= 2 {
                        continue;
                    }
                    members.remove(at);
                } else {
                    out = node.add_learner(&name).unwrap();
                    if node.matched(&name).unwrap_or(0) < node.commit_index() {
                        self.post(i, out, loss);
                        continue;
                    }
                    members.push(name.clone());
                }
                let (index, more) = node.propose_config(&format!("CF {}", members.join(","))).unwrap();
                self.changes += usize::from(index.is_some());
                out.extend(more);
                self.post(i, out, loss);
            }
        }

        fn propose(&mut self, data: &str, loss: u64) {
            for i in 0..self.nodes.len() {
                let Some(node) = self.nodes[i].as_mut() else { continue };
                if node.role() == Role::Leader {
                    let (_, out) = node.propose(data).unwrap();
                    self.post(i, out, loss);
                }
            }
        }
    }

    #[test]
    fn committed_entries_survive_losses_partitions_and_crashes() {
        let mut total = 0;
        for seed in 1..=150 {
            let size = if seed % 3 == 0 { 5 } else { 3 };
            let mut sim = Sim::new(size, seed);
            for step in 0..1500 {
                if step % 100 == 0 {
                    let which = sim.roll(size as u64) as usize;
                    match sim.roll(5) {
                        0 => sim.cut[which] = true,
                        1 => sim.crash(which),
                        2 => sim.cut = vec![false; size],
                        3 => (0..size).filter(|i| sim.nodes[*i].is_none()).collect::<Vec<_>>().into_iter().for_each(|i| sim.start(i)),
                        _ => {}
                    }
                }
                if step % 7 == 0 {
                    sim.propose(&format!("m{step}"), 10);
                }
                sim.step(10);
            }
            // Healed, the cluster converges and keeps working.
            sim.cut = vec![false; size];
            (0..size).filter(|i| sim.nodes[*i].is_none()).collect::<Vec<_>>().into_iter().for_each(|i| sim.start(i));
            for _ in 0..600 {
                sim.step(0);
            }
            sim.propose("last", 0);
            for _ in 0..100 {
                sim.step(0);
            }
            total += sim.committed.len();
            assert_eq!(sim.committed.last().map(|e| e.data.as_str()), Some("last"), "seed {seed}");
            for applied in &sim.applied {
                assert_eq!(applied, &sim.committed, "seed {seed}");
            }
        }
        assert!(total > 150 * 60, "the runs must commit a fair amount, committed {total}");
    }

    #[test]
    fn with_compaction_lagging_and_restarted_nodes_get_the_state_from_a_snapshot() {
        let mut installs = 0;
        for seed in 1..=150 {
            let size = if seed % 3 == 0 { 5 } else { 3 };
            let mut sim = Sim::new(size, seed);
            sim.compaction = 3;
            for step in 0..1500 {
                if step % 100 == 0 {
                    let which = sim.roll(size as u64) as usize;
                    match sim.roll(5) {
                        0 => sim.cut[which] = true,
                        1 => sim.crash(which),
                        2 => sim.cut = vec![false; size],
                        3 => (0..size).filter(|i| sim.nodes[*i].is_none()).collect::<Vec<_>>().into_iter().for_each(|i| sim.start(i)),
                        _ => {}
                    }
                }
                if step % 7 == 0 {
                    sim.propose(&format!("m{step}"), 10);
                }
                sim.step(10);
            }
            sim.cut = vec![false; size];
            (0..size).filter(|i| sim.nodes[*i].is_none()).collect::<Vec<_>>().into_iter().for_each(|i| sim.start(i));
            for _ in 0..600 {
                sim.step(0);
            }
            sim.propose("last", 0);
            for _ in 0..100 {
                sim.step(0);
            }
            assert_eq!(sim.committed.last().map(|e| e.data.as_str()), Some("last"), "seed {seed}");
            for applied in &sim.applied {
                assert_eq!(applied, &sim.committed, "seed {seed}");
            }
            installs += sim.installs;
        }
        assert!(installs > 50, "snapshots must really be used, installed {installs}");
    }

    #[test]
    fn a_file_log_can_drop_its_head_and_be_reopened() {
        let dir = std::env::temp_dir().join(format!("macbeth-raft-compact-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let entry = |term, data: &str| Entry { term, data: data.to_string() };
        {
            let mut log = FileStorage::open(&dir).unwrap();
            log.append(&[entry(1, "a"), entry(1, "b"), entry(2, "c"), entry(2, "d")]).unwrap();
            log.compact(2).unwrap();
            assert_eq!((log.base_index(), log.last_index(), log.term_at(2), log.term_at(3)), (2, 4, 1, 2));
            log.append(&[entry(3, "e")]).unwrap();
            assert_eq!(log.entries(3, 10).unwrap(), [entry(2, "c"), entry(2, "d"), entry(3, "e")]);
            log.truncate_from(5).unwrap();
        }
        let mut log = FileStorage::open(&dir).unwrap();
        assert_eq!((log.base_index(), log.last_index(), log.term_at(2)), (2, 4, 1));
        assert_eq!(log.entries(4, 10).unwrap(), [entry(2, "d")]);
        log.reset(10, 4).unwrap();
        assert_eq!((log.base_index(), log.last_index(), log.term_at(10)), (10, 10, 4));
        log.append(&[entry(4, "f")]).unwrap();
        drop(log);
        let log = FileStorage::open(&dir).unwrap();
        assert_eq!((log.base_index(), log.last_index()), (10, 11));
        assert_eq!(log.entries(11, 10).unwrap(), [entry(4, "f")]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_leader_cut_from_the_majority_steps_down_and_commits_nothing() {
        let mut sim = Sim::new(3, 7);
        for _ in 0..300 {
            sim.step(0);
        }
        let old = (0..3).find(|i| sim.nodes[*i].as_ref().unwrap().role() == Role::Leader).expect("a leader");
        sim.cut[old] = true;
        let before = sim.committed.len();
        let (_, out) = sim.nodes[old].as_mut().unwrap().propose("lost").unwrap();
        sim.post(old, out, 0);
        for _ in 0..300 {
            sim.step(0);
        }
        assert_ne!(sim.nodes[old].as_ref().unwrap().role(), Role::Leader);
        assert!(sim.committed.len() > before, "the majority elected a new leader");
        sim.cut[old] = false;
        for _ in 0..300 {
            sim.step(0);
        }
        assert!(sim.committed.iter().all(|e| e.data != "lost"));
        assert_eq!(sim.applied[old], sim.committed);
    }

    #[test]
    fn a_cut_off_node_does_not_raise_its_term_or_depose_the_leader_when_it_returns() {
        let mut sim = Sim::new(3, 11);
        for _ in 0..300 {
            sim.step(0);
        }
        let leader = (0..3).find(|i| sim.nodes[*i].as_ref().unwrap().role() == Role::Leader).expect("a leader");
        let term = sim.nodes[leader].as_ref().unwrap().term();
        let lost = (leader + 1) % 3;
        sim.cut[lost] = true;
        for _ in 0..600 {
            sim.step(0);
        }
        assert_eq!(sim.nodes[lost].as_ref().unwrap().term(), term, "no election without a majority to vote");
        sim.cut[lost] = false;
        for _ in 0..300 {
            sim.step(0);
        }
        assert_eq!(sim.nodes[leader].as_ref().unwrap().role(), Role::Leader);
        assert_eq!(sim.nodes[leader].as_ref().unwrap().term(), term);
    }

    #[test]
    fn a_node_that_lost_its_disk_is_filled_again() {
        let mut sim = Sim::new(3, 9);
        for _ in 0..300 {
            sim.step(0);
        }
        for i in 0..20 {
            sim.propose(&format!("w{i}"), 0);
            sim.step(0);
        }
        for _ in 0..100 {
            sim.step(0);
        }
        let leader = (0..3).find(|&i| sim.nodes[i].as_ref().is_some_and(|n| n.role() == Role::Leader)).unwrap();
        let wiped = (leader + 1) % 3;
        sim.crash(wiped);
        sim.disks[wiped] = MemoryStorage::default();
        sim.start(wiped);
        for _ in 0..600 {
            sim.step(0);
        }
        assert_eq!(sim.applied[wiped], sim.committed);
    }

    #[test]
    fn leadership_is_handed_to_the_node_asked_for() {
        for seed in 1..=50 {
            let mut sim = Sim::new(3, seed);
            (0..300).for_each(|_| sim.step(0));
            let old = (0..3).find(|i| sim.nodes[*i].as_ref().unwrap().role() == Role::Leader).unwrap();
            let target = (old + 1) % 3;
            sim.propose("a", 0);
            (0..30).for_each(|_| sim.step(0));
            let name = sim.ids[target].clone();
            let out = sim.nodes[old].as_mut().unwrap().transfer_leadership(&name);
            sim.post(old, out, 0);
            // Well before any election timeout.
            (0..30).for_each(|_| sim.step(0));
            assert_eq!(sim.nodes[target].as_ref().unwrap().role(), Role::Leader, "seed {seed}");
        }
    }

    #[test]
    fn voters_are_added_and_removed_one_at_a_time_through_faults() {
        let (mut changes, mut installs) = (0, 0);
        for seed in 1..=150 {
            let mut sim = Sim::growing(6, 3, seed);
            sim.compaction = if seed % 2 == 0 { 3 } else { 0 };
            let mut faults = seed * 7919;
            let mut roll = move |n: u64| {
                faults = faults.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                (faults >> 33) % n
            };
            let mut target = 3;
            for step in 0..2500 {
                if step % 100 == 0 {
                    let which = roll(6) as usize;
                    match roll(6) {
                        0 => sim.cut[which] = true,
                        1 => sim.crash(which),
                        2 => sim.cut.iter_mut().for_each(|c| *c = false),
                        3 | 4 => (0..6).for_each(|i| {
                            if sim.nodes[i].is_none() {
                                sim.start(i);
                            }
                        }),
                        _ => {}
                    }
                }
                if step % 150 == 0 {
                    target = roll(6) as usize;
                }
                if step % 25 == 0 {
                    sim.change(target, 10);
                    target = if step % 150 == 100 { roll(6) as usize } else { target };
                }
                if step % 7 == 0 {
                    sim.propose(&format!("m{step}"), 10);
                }
                if step % 170 == 3 {
                    sim.hand_over(roll(6) as usize, 10);
                }
                sim.step(10);
            }
            sim.cut.iter_mut().for_each(|c| *c = false);
            for i in 0..6 {
                if sim.nodes[i].is_none() {
                    sim.start(i);
                }
            }
            for _ in 0..800 {
                sim.step(0);
            }
            sim.propose("last", 0);
            for _ in 0..300 {
                sim.step(0);
            }
            assert_eq!(sim.committed.last().unwrap().data, "last", "seed {seed}: the cluster did not recover");
            let members = sim.nodes.iter().flatten().find(|n| n.role() == Role::Leader).unwrap().members();
            for member in &members {
                let i = sim.ids.iter().position(|id| id == member).unwrap();
                assert_eq!(sim.applied[i], sim.committed, "seed {seed}: voter {member}");
            }
            changes += sim.changes;
            installs += sim.installs;
        }
        assert!(changes > 600 && installs > 50, "the runs must change membership and use snapshots: {changes} {installs}");
    }

    #[test]
    fn a_batch_is_committed_in_order() {
        let mut sim = Sim::new(3, 5);
        for _ in 0..300 {
            sim.step(0);
        }
        let leader = (0..3).find(|i| sim.nodes[*i].as_ref().unwrap().role() == Role::Leader).expect("a leader");
        let names: Vec<String> = (0..1500).map(|i| format!("b{i}")).collect();
        let (first, out) = sim.nodes[leader].as_mut().unwrap().propose_batch(&names.iter().map(String::as_str).collect::<Vec<_>>()).unwrap();
        assert!(first.is_some());
        sim.post(leader, out, 0);
        for _ in 0..300 {
            sim.step(0);
        }
        let data: Vec<&str> = sim.committed.iter().map(|e| e.data.as_str()).filter(|d| !d.is_empty()).collect();
        assert_eq!(data, names);
    }

    #[test]
    fn the_file_storage_keeps_state_and_entries_and_drops_a_torn_line() {
        let dir = std::env::temp_dir().join(format!("macbeth-raft-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let entry = |term, data: &str| Entry { term, data: data.to_string() };
        {
            let mut s = FileStorage::open(&dir).unwrap();
            s.set_state(3, Some("n1")).unwrap();
            s.append(&[entry(1, "a b"), entry(2, ""), entry(3, "c")]).unwrap();
            s.truncate_from(3).unwrap();
            s.append(&[entry(3, "d")]).unwrap();
        }
        OpenOptions::new().append(true).open(dir.join("raft.log")).unwrap().write_all(b"3 torn").unwrap();
        let s = FileStorage::open(&dir).unwrap();
        assert_eq!((s.term(), s.voted_for(), s.last_index()), (3, Some("n1"), 3));
        assert_eq!(s.entries(1, 10).unwrap(), vec![entry(1, "a b"), entry(2, ""), entry(3, "d")]);
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn messages_round_trip() {
        let messages = [
            Message::RequestVote { term: 1, last_index: 2, last_term: 3, pre: false },
            Message::RequestVote { term: 1, last_index: 2, last_term: 3, pre: true },
            Message::Vote { term: 4, granted: true, pre: false },
            Message::Vote { term: 4, granted: false, pre: true },
            Message::Append { term: 1, prev_index: 0, prev_term: 0, commit: 2, entries: vec![Entry { term: 1, data: String::new() }, Entry { term: 1, data: "x y".into() }] },
            Message::Appended { term: 9, success: false, index: 5 },
            Message::Snapshot { term: 2, index: 40, last_term: 1, at: 3, done: true, have: String::new(), lines: vec!["X a 1".into(), String::new()] },
            Message::Snapshotted { term: 2, index: 40, have: "I=40;M=7".into() },
            Message::Snapshotted { term: 2, index: 40, have: String::new() },
        ];
        for message in messages {
            let text = encode(&message);
            let mut lines = text.lines();
            assert_eq!(decode(|| Ok(lines.next().unwrap().to_string())).unwrap(), message);
        }
    }
}
