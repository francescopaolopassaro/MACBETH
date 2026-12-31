//! Cluster mode: the server is a replica of a Raft log (`macbeth_core::raft`), with automatic failover.
//!
//! What is replicated are commands: every node applies the committed ones in the same order, with the time chosen by
//! the leader, so that all of them hold the same main log, partitioned topics, group offsets, queues and exchanges.
//! A command is accepted by the leader only, and answered once a majority has it on disk.
//!
//! The Raft log, with the last snapshot (see `snapshot.rs`), is the only source: at start the data directory is cut
//! back to the snapshot and the entries after it are applied again, so files are not flushed one by one. Every so many
//! entries a snapshot is saved and the head of the log dropped; a follower that needs it gets the state instead.
//! Retention and compaction of the message logs are off. Retained messages, MQTT sessions and the services
//! (deduplication, presence) stay on the node the client is connected to; group membership is the leader's.
//!
//! Entries:
//!   `<qos> <ts> <topic> <=key|-> <payload>`               publish (same as .NET)
//!   `PC <topic> <partitions>`                             create a partitioned topic (same as .NET)
//!   `PG <topic> <partitions>`                             add partitions to it (same as .NET)
//!   `PP <producer|-> <seq> <ts> <topic> <=key|-> <payload>`  publish to it (same as .NET)
//!   `TX <producer|-> <seq> <op>...`                       transaction and group offsets (same as .NET)
//!   `RS <ts> <line>`                                      a command of the queues or exchanges of this implementation
//!
//! Peers talk over one connection per direction: `HELLO <node> <token> <implementation>`, then Raft messages. With
//! TLS both ends present a certificate signed by the cluster CA; without TLS only loopback addresses are accepted.

use crate::{b64_decode, b64_encode, partitions, snapshot, txn, State};
use macbeth_core::frame::Envelope;
use macbeth_core::password::equal_ct;
use macbeth_core::raft::{self, FileStorage, Message, Outbox, Raft, Role, Storage, Timing};
use macbeth_log::partitioned::key_hash;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Mutex, Weak};
use std::thread;
use std::time::{Duration, Instant};

/// How long a command waits for the majority.
/// How long adding a node waits for it to catch up.
const JOIN_TIMEOUT: Duration = Duration::from_secs(60);
const COMMIT_TIMEOUT: Duration = Duration::from_secs(5);
/// Longest line a peer may send.
const MAX_LINE: u64 = 4 * 1024 * 1024;
/// Longest command.
const MAX_COMMAND: usize = 3 * 1024 * 1024;
/// How often the position of the last delivered entry is saved.
const MARKER_EVERY: Duration = Duration::from_millis(200);
/// Entries between two snapshots, unless told otherwise.
pub const SNAPSHOT_EVERY: u64 = 10_000;
/// A Raft log this large gets a snapshot whatever the number of entries.
const LOG_BYTES: u64 = 256 * 1024 * 1024;

pub struct Tls {
    pub server: Arc<rustls::ServerConfig>,
    pub client: Arc<rustls::ClientConfig>,
}

impl Tls {
    /// `server` and `client` are (certificate, key) pairs in PEM; both sides verify the other against `ca`.
    pub fn from_pem(ca: &[u8], server: (&[u8], &[u8]), client: (&[u8], &[u8])) -> io::Result<Self> {
        let other = |e: &dyn std::fmt::Display| io::Error::new(io::ErrorKind::InvalidInput, e.to_string());
        let server = crate::mqtt_tls::load_config_with_client_ca(server.0, server.1, Some(ca))?;
        let mut roots = rustls::RootCertStore::empty();
        for certificate in CertificateDer::pem_slice_iter(ca) {
            roots.add(certificate.map_err(|e| other(&e))?).map_err(|e| other(&e))?;
        }
        let chain = CertificateDer::pem_slice_iter(client.0).collect::<Result<Vec<_>, _>>().map_err(|e| other(&e))?;
        let key = PrivateKeyDer::from_pem_slice(client.1).map_err(|e| other(&e))?;
        #[allow(deprecated)] // same provider as the server
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| other(&e))?
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)
            .map_err(|e| other(&e))?;
        Ok(Self { server, client: Arc::new(client) })
    }
}

pub struct Config {
    pub id: String,
    /// The other members: (node id, host:port).
    pub peers: Vec<(String, String)>,
    pub token: String,
    pub tls: Option<Tls>,
    /// Entries applied between two snapshots.
    pub snapshot_every: u64,
    /// Shortest wait without a leader before an election, in milliseconds; the longest is twice this.
    pub election_ms: u64,
    /// This node is being added to a running cluster: it has no vote until the leader admits it.
    pub join: bool,
    /// One server state and Raft directory for each partition group (see `group_state`); empty keeps every partition
    /// in the one replicated log. The same number on every node, fixed with the first start.
    pub groups: Vec<(Arc<State>, PathBuf)>,
}

pub const MAX_PARTITION_GROUPS: usize = 64;

/// The state that holds the partitions of one group, under `<data>.group<n>`.
pub fn group_state(data: &str, group: usize, retention: crate::retention::Retention) -> io::Result<(Arc<State>, PathBuf)> {
    let data = format!("{data}.group{group}");
    reset_derived(&data)?;
    let mut log = macbeth_log::Log::open(&data, retention.segment_bytes.unwrap_or(macbeth_log::DEFAULT_SEGMENT_BYTES))?;
    log.set_segment_max_age(retention.segment_age_ms);
    let mut state = State::new(log, macbeth_log::groups::Groups::open(format!("{data}.groups"))?);
    state.fsync = false;
    state.retention = retention;
    state.partitioned_dir = format!("{data}.partitioned").into();
    state.open_transactions(format!("{data}.transaction").into())?;
    state.exchanges = Mutex::new(crate::exchanges::Exchanges::open(format!("{data}.exchanges").into())?);
    Ok((Arc::new(state), format!("{data}.raft").into()))
}

/// What the logs of a node share: one identity, one set of peers.
struct Node {
    id: String,
    peers: Vec<(String, String)>,
    token: String,
    tls: Option<Arc<Tls>>,
    snapshot_every: u64,
    election_ms: u64,
    join: bool,
    groups: usize,
}

/// The records of a topic in the partition groups.
struct GroupRecords {
    cluster: Weak<Cluster>,
    topic: String,
}

impl GroupRecords {
    fn shard(&self, partition: u32) -> Option<Arc<Mutex<macbeth_log::partitioned::PartitionedTopic>>> {
        let shard = self.cluster.upgrade()?.shard_state(&self.topic, partition)?.partitioned(&self.topic).ok().flatten()?;
        let known = partition < shard.lock().unwrap().partition_count();
        known.then_some(shard)
    }
}

impl macbeth_log::partitioned::Remote for GroupRecords {
    fn bounds(&self, partition: u32) -> (i64, i64) {
        self.shard(partition).and_then(|s| s.lock().unwrap().bounds(partition)).unwrap_or_default()
    }

    fn read(&self, partition: u32, from: i64, max: usize) -> io::Result<Vec<macbeth_core::frame::Record>> {
        self.shard(partition).map_or_else(|| Ok(Vec::new()), |s| s.lock().unwrap().read(partition, from, max))
    }
}

/// How this node reaches another.
struct Link {
    address: String,
    sender: SyncSender<Message>,
}

struct Dialer {
    hello: String,
    tls: Option<Arc<Tls>>,
}

impl Dialer {
    fn link(&self, address: &str) -> Link {
        let (sender, receiver) = sync_channel(64);
        let (hello, to, tls) = (self.hello.clone(), address.to_string(), self.tls.clone());
        thread::spawn(move || send_loop(&to, &hello, tls.as_deref(), &receiver));
        Link { address: address.to_string(), sender }
    }

    /// Without TLS the cluster stays on this machine.
    fn may_reach(&self, address: &str) -> bool {
        self.tls.is_some() || address.to_socket_addrs().is_ok_and(|mut a| a.all(|a| a.ip().is_loopback()))
    }
}

#[derive(Debug)]
pub enum PublishError {
    /// Publish to the leader, when one is known.
    NotLeader(Option<String>),
    /// No answer from a majority in time: the message may or may not be committed later.
    Timeout,
    Io(io::Error),
}

impl PublishError {
    pub fn reply(&self) -> String {
        match self {
            PublishError::NotLeader(leader) => format!("ERR not leader {}", leader.as_deref().unwrap_or("-")),
            PublishError::Timeout => "ERR timeout: the command may or may not be committed".to_string(),
            PublishError::Io(e) => format!("ERR {e}"),
        }
    }
}

struct Inner {
    raft: Raft<FileStorage>,
    /// Commands waiting for their entry: index -> (term, where the reply goes).
    waiting: HashMap<u64, (u64, SyncSender<Option<String>>)>,
    peers: HashMap<String, Link>,
    /// Peers that said they are not this implementation.
    foreign: HashSet<String>,
    /// Entries up to here were applied by an earlier run: their messages were delivered then.
    delivered: u64,
    /// `delivered` is saved from time to time, not at every commit: that would slow every publish down.
    marker: PathBuf,
    saved: u64,
    saved_at: Instant,
    dir: PathBuf,
    snapshot_every: u64,
    /// The last snapshot: where it is and how long the logs were.
    snapshot: snapshot::Meta,
    partitions_at: BTreeMap<(String, u32), i64>,
    /// Its lines, read when a follower needs them, and what was read ahead for each.
    sending: Option<Arc<Vec<String>>>,
    read_ahead: HashMap<String, snapshot::ReadAhead>,
    /// The snapshot being taken in from the leader.
    installing: Option<snapshot::Install>,
    trimmed: bool,
}

pub struct Cluster {
    inner: Mutex<Inner>,
    /// Commands not yet proposed. Whoever takes the lock of `inner` proposes all of them with one write to disk.
    pending: Mutex<Vec<(String, SyncSender<Option<String>>)>>,
    state: Weak<State>,
    started: Instant,
    dialer: Dialer,
    /// Set in a partition group: the cluster it belongs to, and its number.
    parent: std::sync::OnceLock<Weak<Cluster>>,
    group: usize,
    /// The partition groups, and the states that hold their records.
    groups: Vec<(Arc<Cluster>, Arc<State>)>,
    round_robin: std::sync::atomic::AtomicUsize,
}

pub(crate) fn key_field(key: Option<&str>) -> String {
    key.map_or_else(|| "-".to_string(), |k| format!("={}", b64_encode(k.as_bytes())))
}

fn encode_publish(envelope: &Envelope, qos: u8, properties: &[u8]) -> String {
    let mut entry = format!(
        "{qos} {} {} {} {}",
        envelope.timestamp_ms,
        b64_encode(envelope.topic.as_bytes()),
        key_field(envelope.key.as_deref()),
        b64_encode(&envelope.payload)
    );
    // MQTT 5: what goes with the message to its subscribers.
    if !properties.is_empty() {
        entry.push(' ');
        entry.push_str(&b64_encode(properties));
    }
    entry
}

/// `<ts> <topic b64> <=key|-> <payload b64>`
pub(crate) fn decode_envelope(ts: &str, topic: &str, key: &str, payload: &str) -> Option<Envelope> {
    let text = |s: &str| b64_decode(s).and_then(|b| String::from_utf8(b).ok());
    let mut envelope = Envelope::new(text(topic)?, b64_decode(payload)?, ts.parse().ok()?);
    if let Some(key) = key.strip_prefix('=') {
        envelope.key = Some(text(key)?);
    }
    Some(envelope)
}

fn bad_entry() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "bad cluster entry")
}

/// Removes what is rebuilt from the Raft log, keeping the message logs up to the snapshot. Call before the files are
/// opened, and only on a node that has a Raft log.
pub fn reset_derived(data: &str) -> io::Result<()> {
    let raft = format!("{data}.raft");
    if !Path::new(&raft).join("raft.log").exists() {
        return Ok(());
    }
    let logs = match snapshot::read(Path::new(&raft))? {
        Some((meta, lines)) => {
            snapshot::cut_back(data, meta, &lines)?;
            Vec::new()
        }
        None => vec![data.to_string(), format!("{data}.partitioned")],
    };
    for dir in logs.into_iter().chain([format!("{data}.groups"), format!("{data}.queues")]) {
        match std::fs::remove_dir_all(dir) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    for file in ["exchanges", "transaction", "transaction.producers", "acl"] {
        match std::fs::remove_file(format!("{data}.{file}")) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(())
}

fn is_node_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 64 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
}

impl Cluster {
    /// Joins the cluster: opens the Raft log in `dir`, listens on `listener` and connects to the peers.
    /// `state` must hold nothing but what `reset_derived` left: it is rebuilt here from the log.
    pub fn start(state: &Arc<State>, config: Config, dir: &Path, listener: TcpListener) -> io::Result<Arc<Cluster>> {
        let refuse = |text: &str| Err(io::Error::new(io::ErrorKind::InvalidInput, text.to_string()));
        if !is_node_name(&config.id) || config.peers.iter().any(|(id, _)| !is_node_name(id) || *id == config.id) {
            return refuse("node names are 1-64 letters, digits, '-', '_' or '.', and all different");
        }
        if config.token.len() < 16 || config.token.contains(char::is_whitespace) {
            return refuse("the cluster token needs at least 16 characters without spaces");
        }
        if config.tls.is_none() {
            let loopback = |address: &str| address.to_socket_addrs().is_ok_and(|mut a| a.all(|a| a.ip().is_loopback()));
            if !listener.local_addr()?.ip().is_loopback() || !config.peers.iter().all(|(_, a)| loopback(a)) {
                return refuse("cluster traffic off this machine needs TLS");
            }
        }
        if config.snapshot_every == 0 {
            return refuse("snapshots need a positive number of entries");
        }
        // The replicated log must be the only source of the data.
        let used = state.log.lock().unwrap().next_offset() > 0
            || !state.queues.lock().unwrap().is_empty()
            || std::fs::read_dir(&state.partitioned_dir).is_ok_and(|mut d| d.next().is_some());
        if !dir.join("raft.log").exists() && used {
            return refuse("cluster mode needs an empty data directory");
        }
        record_groups(dir, config.groups.len())?;

        let node = Node {
            id: config.id,
            peers: config.peers,
            token: config.token,
            tls: config.tls.map(Arc::new),
            snapshot_every: config.snapshot_every,
            election_ms: config.election_ms,
            join: config.join,
            groups: config.groups.len(),
        };
        let groups = config
            .groups
            .into_iter()
            .enumerate()
            .map(|(i, (state, dir))| Cluster::open(&state, &node, &dir, i, Vec::new()).map(|c| (c, state)))
            .collect::<io::Result<Vec<_>>>()?;
        let cluster = Cluster::open(state, &node, dir, 0, groups)?;
        for (group, _) in &cluster.groups {
            let _ = group.parent.set(Arc::downgrade(&cluster));
        }

        for one in cluster.groups.iter().map(|(c, _)| c).chain([&cluster]) {
            let ticking = Arc::downgrade(one);
            thread::spawn(move || {
                while let Some(cluster) = ticking.upgrade() {
                    cluster.step(|raft, now| raft.tick(now));
                    drop(cluster);
                    thread::sleep(Duration::from_millis(20));
                }
            });
        }
        for (group, _) in &cluster.groups {
            let supervised = Arc::downgrade(group);
            thread::spawn(move || {
                while let Some(group) = supervised.upgrade() {
                    group.supervise();
                    drop(group);
                    thread::sleep(Duration::from_millis(500));
                }
            });
        }
        let accepting = Arc::downgrade(&cluster);
        let (token, tls) = (node.token, node.tls);
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (cluster, token, tls) = (accepting.clone(), token.clone(), tls.clone());
                thread::spawn(move || {
                    let _ = receive_loop(stream, &token, tls.as_deref(), &cluster);
                });
            }
        });
        Ok(cluster)
    }

    /// Opens one replicated log of the node: the main one (with its `groups`), or that of partition group `group`.
    fn open(state: &Arc<State>, node: &Node, dir: &Path, group: usize, groups: Vec<(Arc<Cluster>, Arc<State>)>) -> io::Result<Arc<Cluster>> {
        let refuse = |text: &str| Err(io::Error::new(io::ErrorKind::InvalidInput, text.to_string()));
        let started = Instant::now();
        let peers: Vec<String> = node.peers.iter().map(|(id, _)| id.clone()).collect();
        let seed = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(1, |d| d.as_nanos() as u64)
            ^ raft_seed(&node.id).wrapping_add(group as u64);
        let mut storage = FileStorage::open(dir)?;
        let saved = snapshot::read(dir)?;
        let meta = saved.as_ref().map_or_else(snapshot::Meta::default, |(meta, _)| *meta);
        if storage.base_index() > meta.index {
            return refuse("the Raft log starts after the snapshot: the data directory is damaged");
        }
        // A crash between saving a snapshot and cutting the log leaves the log behind it.
        if meta.index > storage.last_index() || (meta.index > storage.base_index() && storage.term_at(meta.index) != meta.term) {
            storage.reset(meta.index, meta.term)?;
        }
        let mut partitions_at = BTreeMap::new();
        if let Some((_, lines)) = &saved {
            snapshot::load(state, lines)?;
            partitions_at = snapshot::positions(lines)?;
        }
        let marker = dir.join("raft.applied");
        let delivered = std::fs::read_to_string(&marker).ok().and_then(|t| t.trim().parse().ok()).unwrap_or(0).max(meta.index);
        let election = node.election_ms;
        let timing = Timing { election_min_ms: election, election_max_ms: election * 2, heartbeat_ms: (election / 6).max(20) };
        let mut raft = Raft::new(&node.id, &peers, storage, timing, seed, 0);
        if node.join {
            raft.join();
        }
        if let Some((_, lines)) = &saved {
            raft.set_base_config(configuration(lines));
        }
        raft.restore_applied(meta.index);
        raft.restore_commit(delivered);
        let channel = match (node.groups, groups.is_empty()) {
            (0, _) => String::new(),
            (count, false) => format!(" -/{count}"),
            (count, true) => format!(" {group}/{count}"),
        };
        let dialer = Dialer { hello: format!("HELLO {} {} rust{channel}\n", node.id, node.token), tls: node.tls.clone() };
        let senders = node.peers.iter().map(|(id, address)| (id.clone(), dialer.link(address))).collect();
        let cluster = Arc::new(Cluster {
            inner: Mutex::new(Inner {
                raft,
                waiting: HashMap::new(),
                peers: senders,
                foreign: HashSet::new(),
                delivered,
                marker,
                saved: delivered,
                saved_at: Instant::now(),
                dir: dir.to_path_buf(),
                snapshot_every: node.snapshot_every,
                snapshot: meta,
                partitions_at,
                sending: None,
                read_ahead: HashMap::new(),
                installing: None,
                trimmed: false,
            }),
            pending: Mutex::new(Vec::new()),
            state: Arc::downgrade(state),
            started,
            dialer,
            parent: std::sync::OnceLock::new(),
            group,
            groups,
            round_robin: std::sync::atomic::AtomicUsize::new(0),
        });
        if state.cluster.set(Arc::clone(&cluster)).is_err() {
            return refuse("this server is already in a cluster");
        }
        {
            let mut inner = cluster.inner.lock().unwrap();
            cluster.learn_addresses(&mut inner);
            cluster.apply(&mut inner)?;
        }
        Ok(cluster)
    }

    pub fn partition_groups(&self) -> usize {
        self.groups.len()
    }

    /// The group that replicates a partition: the same on every node, .NET or Rust.
    fn group_of(&self, topic: &str, partition: u32) -> usize {
        ((u64::from(key_hash(topic)) + u64::from(partition)) % self.groups.len() as u64) as usize
    }

    fn shard_state(&self, topic: &str, partition: u32) -> Option<&Arc<State>> {
        (!self.groups.is_empty()).then(|| &self.groups[self.group_of(topic, partition)].1)
    }

    /// Makes a topic of this node read its records from the groups.
    pub(crate) fn attach(self: &Arc<Cluster>, name: &str, topic: &mut macbeth_log::partitioned::PartitionedTopic) {
        if !self.groups.is_empty() && !topic.has_remote() {
            topic.set_remote(Arc::new(GroupRecords { cluster: Arc::downgrade(self), topic: name.to_string() }));
        }
    }

    /// The node that takes the publishes of a partition, when known.
    pub fn partition_leader(&self, topic: &str, partition: u32) -> Option<String> {
        let cluster = if self.groups.is_empty() { self } else { &*self.groups[self.group_of(topic, partition)].0 };
        cluster.inner.lock().unwrap().raft.leader().map(str::to_owned)
    }

    /// Retention of the partitions held by the groups; each group's leader decides for it.
    pub(crate) fn retain_groups(&self) -> io::Result<usize> {
        self.groups.iter().map(|(_, state)| state.apply_retention()).sum()
    }

    /// Publishes to the group of the message's partition. A key decides the partition; without one, a partition this
    /// node leads takes it, or, for a producer with sequence numbers, one that a retry finds again.
    pub fn publish_partitioned(&self, envelope: &Envelope, partitions: u32, producer: Option<(&str, u64)>) -> Result<String, PublishError> {
        let topic = envelope.topic.as_str();
        let partition = match (&envelope.key, producer) {
            (Some(key), _) => key_hash(key) % partitions,
            (None, Some((id, sequence))) => key_hash(&format!("{id}/{sequence}")) % partitions,
            (None, None) => {
                let led: Vec<u32> = (0..partitions).filter(|p| self.groups[self.group_of(topic, *p)].0.is_leader()).collect();
                if led.is_empty() {
                    return Err(PublishError::NotLeader(self.partition_leader(topic, 0)));
                }
                led[self.round_robin.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % led.len()]
            }
        };
        let (group, state) = &self.groups[self.group_of(topic, partition)];
        if !group.is_leader() {
            return Err(group.not_leader());
        }
        // A group learns of a topic, or of its new partitions, from its own log: no order between logs matters.
        match state.partitioned(topic).map_err(PublishError::Io)? {
            None => drop(group.execute(format!("PC {topic} {partitions}"))?),
            Some(shard) => {
                let count = shard.lock().unwrap().partition_count();
                if count < partitions {
                    group.execute(format!("PG {topic} {partitions}"))?;
                }
            }
        }
        let (id, sequence) = producer.unwrap_or(("-", 0));
        group.execute(format!(
            "PQ {partition} {id} {sequence} {} {} {} {}",
            envelope.timestamp_ms,
            b64_encode(topic.as_bytes()),
            key_field(envelope.key.as_deref()),
            b64_encode(&envelope.payload)
        ))
    }

    fn address_of(&self, id: &str) -> Option<String> {
        let inner = self.inner.lock().unwrap();
        let added = inner.raft.config().and_then(|c| c.split(' ').skip(2).filter_map(|p| p.split_once('=')).find(|(i, _)| *i == id).map(|(_, a)| a.to_string()));
        added.or_else(|| inner.peers.get(id).map(|link| link.address.clone()))
    }

    /// The leader of a group gives it the members of the cluster, and hands over to the node meant to lead it. A change
    /// that does not go through now is tried again later.
    fn supervise(&self) {
        let Some(parent) = self.parent.get().and_then(Weak::upgrade) else { return };
        if !self.is_leader() {
            return;
        }
        let (wanted, members) = (parent.members(), self.members());
        if let Some(missing) = wanted.iter().find(|m| !members.contains(m)) {
            if let Some(address) = parent.address_of(missing) {
                let _ = self.add_node(missing, &address);
            }
        } else if let Some(extra) = members.iter().find(|m| !wanted.contains(m)) {
            let _ = self.remove_node(extra);
        } else {
            // Spread over the nodes, so that each does part of the work.
            let preferred = &members[self.group % members.len()];
            let mut inner = self.inner.lock().unwrap();
            if preferred != inner.raft.id() {
                let out = inner.raft.transfer_leadership(preferred);
                self.send(&mut inner, out);
            }
        }
    }

    /// The log a connection is for: `g/n` names a partition group, `-/n` or nothing the main one.
    fn target(self: &Arc<Cluster>, words: &[&str]) -> Option<Arc<Cluster>> {
        if self.groups.is_empty() {
            return words.is_empty().then(|| Arc::clone(self));
        }
        let [word] = words else { return None };
        match word.split_once('/') {
            Some((group, count)) if count.parse() == Ok(self.groups.len()) => match group {
                "-" => Some(Arc::clone(self)),
                g => g.parse::<usize>().ok().and_then(|g| self.groups.get(g)).map(|(c, _)| Arc::clone(c)),
            },
            _ => {
                eprintln!("cluster: refused a node with a different number of partition groups");
                None
            }
        }
    }

    fn now_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    /// Runs one Raft step, sends what it produced and applies what became committed.
    fn step(&self, run: impl FnOnce(&mut Raft<FileStorage>, u64) -> io::Result<Outbox>) {
        let now = self.now_ms();
        let mut inner = self.inner.lock().unwrap();
        match run(&mut inner.raft, now) {
            Ok(mut out) => {
                if let Err(e) = self.take_chunk(&mut inner, &mut out) {
                    stop(&e);
                }
                self.learn_addresses(&mut inner);
                self.send(&mut inner, out);
            }
            Err(e) => eprintln!("cluster: {e}"),
        }
        if let Err(e) = self.apply(&mut inner) {
            stop(&e);
        }
        if inner.delivered > inner.saved && inner.saved_at.elapsed() >= MARKER_EVERY {
            // Not flushed: after a crash a few messages may be delivered to subscribers again.
            match std::fs::write(&inner.marker, inner.delivered.to_string()) {
                Ok(()) => inner.saved = inner.delivered,
                Err(e) => eprintln!("cluster: {e}"),
            }
            inner.saved_at = Instant::now();
        }
    }

    fn apply(&self, inner: &mut Inner) -> io::Result<()> {
        let committed = inner.raft.take_committed()?;
        let Some(state) = self.state.upgrade() else { return Ok(()) };
        let Some(last) = committed.last().map(|(index, _)| *index) else { return Ok(()) };
        for (index, entry) in committed {
            let reply = if entry.data.is_empty() {
                None
            } else {
                inner.trimmed |= entry.data.starts_with("LT "); // a snapshot follows, so that the files can go
                Some(apply_entry(&state, &entry.data, index > inner.delivered)?)
            };
            if let Some((term, waiter)) = inner.waiting.remove(&index) {
                let _ = waiter.send(reply.filter(|_| term == entry.term));
            }
        }
        inner.delivered = inner.delivered.max(last);
        self.save_snapshot(inner, &state)
    }

    /// Saves a snapshot when enough has been applied since the last one, and drops the head of the Raft log.
    fn save_snapshot(&self, inner: &mut Inner, state: &State) -> io::Result<()> {
        let applied = inner.raft.applied_index();
        let since = applied.saturating_sub(inner.snapshot.index);
        let large = inner.raft.storage.size_bytes() > LOG_BYTES;
        if since == 0 || (since < inner.snapshot_every && !(large && since >= 16) && !inner.trimmed) {
            return Ok(());
        }
        let mut lines = snapshot::export(state)?;
        let config = inner.raft.config_at(applied).map(str::to_owned);
        lines.extend(config.iter().map(|c| format!("MB {}", &c[3..])));
        snapshot::sync_logs(state, inner.snapshot.main, &inner.partitions_at)?;
        let meta = snapshot::Meta { index: applied, term: inner.raft.storage.term_at(applied), main: state.log.lock().unwrap().next_offset() };
        snapshot::write(&inner.dir, meta, &lines)?;
        inner.partitions_at = snapshot::positions(&lines)?;
        inner.snapshot = meta;
        inner.sending = None;
        inner.read_ahead.clear();
        inner.trimmed = false;
        inner.raft.set_base_config(config);
        state.reclaim()?; // no restart can need what is before the starts saved just now
        // Some entries stay, so that a follower a little behind gets them and not the whole state.
        let keep = (inner.snapshot_every / 4).min(1000);
        inner.raft.storage.compact(applied.saturating_sub(keep))?;
        if inner.raft.storage.size_bytes() > LOG_BYTES {
            inner.raft.storage.compact(applied)?;
        }
        Ok(())
    }

    /// Connects to the nodes a configuration names and this one does not reach yet.
    fn learn_addresses(&self, inner: &mut Inner) {
        let Some(config) = inner.raft.config() else { return };
        let named: Vec<(String, String)> = config.split(' ').skip(2).filter_map(|p| p.split_once('=')).map(|(i, a)| (i.to_string(), a.to_string())).collect();
        for (id, address) in named {
            if id != inner.raft.id() && inner.peers.get(&id).is_none_or(|link| link.address != address) && self.dialer.may_reach(&address) {
                let link = self.dialer.link(&address);
                inner.peers.insert(id, link);
            }
        }
    }

    /// The voters, sorted.
    pub fn members(&self) -> Vec<String> {
        self.inner.lock().unwrap().raft.members()
    }

    /// Adds a voter: fills the new node first, so that the cluster does not wait for it. Call on the leader.
    pub fn add_node(&self, id: &str, address: &str) -> Result<(), PublishError> {
        let refuse = |text: &str| Err(PublishError::Io(io::Error::new(io::ErrorKind::InvalidInput, text.to_string())));
        if !is_node_name(id) || address.contains(char::is_whitespace) || !address.contains(':') {
            return refuse("a node name and its host:port are needed");
        }
        if !self.dialer.may_reach(address) {
            return refuse("cluster traffic off this machine needs TLS");
        }
        {
            let mut inner = self.inner.lock().unwrap();
            if inner.raft.role() != Role::Leader {
                drop(inner);
                return Err(self.not_leader());
            }
            if inner.raft.members().iter().any(|m| m == id) {
                return refuse("that node is already a member");
            }
            let link = self.dialer.link(address);
            inner.peers.insert(id.to_string(), link);
            let out = inner.raft.add_learner(id).map_err(PublishError::Io)?;
            self.send(&mut inner, out);
        }
        let result = self.change(id, Some(address), JOIN_TIMEOUT);
        if result.is_err() {
            self.inner.lock().unwrap().raft.remove_learner(id);
        }
        result
    }

    /// Removes a voter, the leader itself included. Call on the leader.
    pub fn remove_node(&self, id: &str) -> Result<(), PublishError> {
        let members = self.members();
        if !members.iter().any(|m| m == id) || members.len() < 2 {
            return Err(PublishError::Io(io::Error::new(io::ErrorKind::InvalidInput, "not a member, or the only one")));
        }
        // The groups of a removed leader elect another without it: the others must be a majority of what there was.
        if !self.groups.is_empty() && members.len() < 3 {
            return Err(PublishError::Io(io::Error::new(io::ErrorKind::InvalidInput, "with partition groups at least two nodes must remain")));
        }
        self.change(id, None, COMMIT_TIMEOUT)
    }

    /// Proposes the configuration with the node added (at `address`, once it has caught up) or removed, and waits
    /// until it is committed.
    fn change(&self, id: &str, address: Option<&str>, timeout: Duration) -> Result<(), PublishError> {
        let until = Instant::now() + timeout;
        let mut proposed: Option<(u64, u64)> = None;
        loop {
            {
                let mut inner = self.inner.lock().unwrap();
                if let Some((index, term)) = proposed {
                    if inner.raft.commit_index() >= index && inner.raft.storage.term_at(index) == term {
                        return Ok(());
                    }
                    // The entry may have been dropped with a snapshot, which only happens once it is applied.
                    if inner.raft.storage.base_index() >= index {
                        return Ok(());
                    }
                } else {
                    if inner.raft.role() != Role::Leader {
                        drop(inner);
                        return Err(self.not_leader());
                    }
                    let caught_up = address.is_none() || inner.raft.matched(id).is_some_and(|m| m >= inner.raft.commit_index());
                    if caught_up {
                        let entry = configuration_entry(&inner.raft, id, address);
                        let (index, out) = inner.raft.propose_config(&entry).map_err(PublishError::Io)?;
                        proposed = index.map(|i| (i, inner.raft.storage.term_at(i)));
                        self.send(&mut inner, out);
                        if let Err(e) = self.apply(&mut inner) {
                            stop(&e);
                        }
                        continue;
                    }
                }
            }
            if Instant::now() >= until {
                return Err(PublishError::Timeout);
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Follower: takes in the chunk the last message carried, if it did.
    fn take_chunk(&self, inner: &mut Inner, out: &mut Outbox) -> io::Result<()> {
        let Some(chunk) = inner.raft.take_chunk() else { return Ok(()) };
        let Some(state) = self.state.upgrade() else { return Ok(()) };
        let mut install = match inner.installing.take() {
            Some(install) => install,
            None => snapshot::Install::begin(&state, chunk.index)?,
        };
        // A subscriber may get these again if the snapshot is not completed.
        install.take(&state, chunk.index, chunk.at, &chunk.lines, |e| state.notify_with(&e.topic, &e.payload, 1, &e.properties))?;
        let meta = snapshot::Meta { index: chunk.index, term: chunk.last_term, main: state.log.lock().unwrap().next_offset() };
        if !install.complete(&state, chunk.done, chunk.at, chunk.lines.len())? {
            out.extend(inner.raft.chunk_taken(&chunk, install.have(&state)?));
            inner.installing = Some(install);
            return Ok(());
        }
        snapshot::load(&state, &install.lines)?;
        snapshot::sync_logs(&state, 0, &BTreeMap::new())?;
        snapshot::write(&inner.dir, meta, &install.lines)?;
        inner.partitions_at = snapshot::positions(&install.lines)?;
        inner.snapshot = meta;
        inner.sending = None;
        state.reclaim()?;
        inner.raft.set_base_config(configuration(&install.lines));
        out.extend(inner.raft.installed(&chunk)?);
        inner.delivered = inner.delivered.max(chunk.index);
        Ok(())
    }

    /// Sends what Raft produced, filling in the snapshot chunks.
    fn send(&self, inner: &mut Inner, out: Outbox) {
        for (to, mut message) in out {
            if let Message::Snapshot { index, last_term, at, done, have, lines, .. } = &mut message {
                let Some(state) = self.state.upgrade() else { return };
                let filled = (|| {
                    let sending = match &inner.sending {
                        Some(sending) => Arc::clone(sending),
                        None => Arc::new(snapshot::read(&inner.dir)?.map(|(_, l)| l).unwrap_or_default()),
                    };
                    inner.sending = Some(Arc::clone(&sending));
                    snapshot::chunk(&state, inner.snapshot, &sending, have, inner.read_ahead.entry(to.clone()).or_default())
                })();
                match filled {
                    Ok(chunk) => {
                        (*index, *last_term) = (inner.snapshot.index, inner.snapshot.term);
                        (*at, *done, *lines) = chunk;
                    }
                    Err(e) => {
                        eprintln!("cluster: cannot send the snapshot to {to}: {e}");
                        continue;
                    }
                }
            }
            // A full queue means the peer is slow or away: the message is dropped, Raft sends it again.
            if let Some(link) = inner.peers.get(&to) {
                let _ = link.sender.try_send(message);
            }
        }
    }

    fn receive(&self, from: &str, message: Message) {
        // A leader that sends entries again needs the logs as they were before an unfinished snapshot.
        if matches!(message, Message::Append { .. }) {
            let mut inner = self.inner.lock().unwrap();
            if let (Some(install), Some(state)) = (inner.installing.take(), self.state.upgrade()) {
                if let Err(e) = install.abort(&state) {
                    stop(&e);
                }
            }
        }
        self.step(|raft, now| raft.receive(from, message, now));
    }

    /// Proposes what is waiting, all of it with one write to disk.
    fn flush(&self, inner: &mut Inner) {
        let batch = std::mem::take(&mut *self.pending.lock().unwrap());
        if batch.is_empty() {
            return;
        }
        let data: Vec<&str> = batch.iter().map(|(d, _)| d.as_str()).collect();
        let (first, out) = match inner.raft.propose_batch(&data) {
            Ok(proposed) => proposed,
            Err(e) => stop(&e), // the entries may be half on disk
        };
        // Without a leader the senders are dropped, which tells the callers.
        let Some((first, term)) = first else { return };
        for (i, (_, answer)) in batch.into_iter().enumerate() {
            inner.waiting.insert(first + i as u64, (term, answer));
        }
        self.send(inner, out);
        if let Err(e) = self.apply(inner) {
            stop(&e);
        }
    }

    /// Replicates a command and returns the reply of applying it, once a majority has it.
    pub fn execute(&self, command: String) -> Result<String, PublishError> {
        if command.len() > MAX_COMMAND || command.contains(['\n', '\r']) {
            return Err(PublishError::Io(io::Error::new(io::ErrorKind::InvalidInput, "the command is too large for the replicated log")));
        }
        let (answer, waiter) = sync_channel(1);
        self.pending.lock().unwrap().push((command, answer));
        self.flush(&mut self.inner.lock().unwrap());
        match waiter.recv_timeout(COMMIT_TIMEOUT) {
            Ok(Some(reply)) => Ok(reply),
            // Not the leader, or another leader's entry took its place: this one is lost.
            Ok(None) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(self.not_leader()),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => Err(PublishError::Timeout),
        }
    }

    pub fn not_leader(&self) -> PublishError {
        PublishError::NotLeader(self.inner.lock().unwrap().raft.leader().map(str::to_owned))
    }

    /// This node and the leader it knows of.
    pub(crate) fn who(&self) -> (String, Option<String>) {
        let inner = self.inner.lock().unwrap();
        (inner.raft.id().to_string(), inner.raft.leader().map(str::to_owned))
    }

    pub fn is_leader(&self) -> bool {
        self.inner.lock().unwrap().raft.role() == Role::Leader
    }

    /// True when some node of the cluster applies other commands (a .NET node without `Portable`).
    pub fn is_mixed(&self) -> bool {
        let inner = self.inner.lock().unwrap();
        let members = inner.raft.members();
        inner.foreign.iter().any(|f| members.contains(f))
    }

    /// Replicates a message and returns its offset once a majority has it.
    pub fn publish(&self, envelope: &Envelope, qos: u8) -> Result<i64, PublishError> {
        self.publish_with(envelope, qos, &[])
    }

    pub fn publish_with(&self, envelope: &Envelope, qos: u8, properties: &[u8]) -> Result<i64, PublishError> {
        let reply = self.execute(encode_publish(envelope, qos, properties))?;
        reply.strip_prefix("OK ").and_then(|o| o.trim().parse().ok()).ok_or_else(|| PublishError::Io(io::Error::other(reply)))
    }

    /// `<node> <leader|follower|candidate> <term> <leader node|-> <messages in the main log>`
    pub fn status(&self) -> String {
        let messages = self.state.upgrade().map_or(0, |s| s.log.lock().unwrap().next_offset());
        let inner = self.inner.lock().unwrap();
        let role = match inner.raft.role() {
            Role::Leader => "leader",
            Role::Follower => "follower",
            Role::Candidate => "candidate",
        };
        format!("{} {role} {} {} {messages}", inner.raft.id(), inner.raft.storage.term(), inner.raft.leader().unwrap_or("-"))
    }
}

/// Going on would leave this node different from the others.
fn stop(error: &io::Error) -> ! {
    eprintln!("cluster: cannot go on: {error}");
    std::process::exit(1);
}

/// Applies one committed command and returns the reply for whoever sent it. `deliver` is false for entries already
/// delivered before a restart.
fn apply_entry(state: &State, data: &str, deliver: bool) -> io::Result<String> {
    let f: Vec<&str> = data.split(' ').collect();
    match f[0] {
        // A change of the voters: Raft itself acts on it.
        "CF" => Ok("OK".to_string()),
        "PC" | "PG" | "PP" | "PQ" => partitions::apply(state, &f),
        "LT" => crate::retention::apply(state, &f),
        "TX" => txn::apply_replicated(state, &f, deliver),
        "AQ" => {
            let mut parts = data.splitn(3, ' ').skip(1);
            let (Some(ts), Some(operation)) = (parts.next().and_then(|t| t.parse().ok()), parts.next()) else { return Err(bad_entry()) };
            if crate::admin::is_operation(operation) {
                return crate::admin::apply(state, operation);
            }
            crate::at_time(ts, || crate::amqp::apply(state, operation).and_then(|reply| state.feed_pending().map(|()| reply)))
        }
        "RS" => {
            let mut parts = data.splitn(3, ' ').skip(1);
            let (Some(ts), Some(line)) = (parts.next().and_then(|t| t.parse().ok()), parts.next()) else { return Err(bad_entry()) };
            let mut out = Vec::new();
            match crate::at_time(ts, || crate::handle(line, state, &mut out).and_then(|()| state.feed_pending())) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::InvalidInput => return Ok(format!("ERR {e}\n")),
                Err(e) => return Err(e),
            }
            String::from_utf8(out).map_err(|_| bad_entry())
        }
        "NS" => Err(io::Error::new(io::ErrorKind::InvalidData, "this entry is a queue command of a .NET node: the cluster mixes implementations")),
        qos => {
            let [_, ts, topic, key, payload, ref more @ ..] = f[..] else { return Err(bad_entry()) };
            let properties = match more {
                [] => Vec::new(),
                [properties] => crate::b64_decode(properties).ok_or_else(bad_entry)?,
                _ => return Err(bad_entry()),
            };
            let mut envelope = decode_envelope(ts, topic, key, payload).ok_or_else(bad_entry)?;
            envelope.properties.clone_from(&properties);
            let offset = state.log.lock().unwrap().append(&envelope)?;
            if deliver {
                state.notify_with(&envelope.topic, &envelope.payload, qos.parse().map_err(|_| bad_entry())?, &properties);
            }
            // The dead-letter copies too, at once: left waiting, each node would take them in at a different point.
            crate::at_time(envelope.timestamp_ms as u64, || state.feed(&envelope).and_then(|()| state.feed_pending()))?;
            Ok(format!("OK {offset}"))
        }
    }
}

/// The number of groups decides where the records of a partition are: it is fixed with the first start.
fn record_groups(dir: &Path, groups: usize) -> io::Result<()> {
    let refuse = |text: String| Err(io::Error::new(io::ErrorKind::InvalidInput, text));
    if groups > MAX_PARTITION_GROUPS {
        return refuse(format!("a cluster has 0 to {MAX_PARTITION_GROUPS} partition groups"));
    }
    let marker = dir.join("groups");
    let had = match std::fs::read_to_string(&marker) {
        Ok(text) => text.trim().parse().map_err(|_| bad_entry())?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if dir.join("raft.log").exists() { 0 } else { groups }
        }
        Err(e) => return Err(e),
    };
    if had != groups {
        return refuse(format!("this data directory has {had} partition groups: that number cannot change"));
    }
    std::fs::create_dir_all(dir)?;
    std::fs::write(marker, groups.to_string())
}

/// The configuration an `MB` line of a snapshot holds.
fn configuration(lines: &[String]) -> Option<String> {
    lines.iter().find_map(|l| l.strip_prefix("MB ")).map(|rest| format!("CF {rest}"))
}

/// `CF <members> [<node>=<address> ...]`: the current configuration with the node added or removed. The addresses
/// are those of the nodes added since the start.
fn configuration_entry(raft: &Raft<FileStorage>, id: &str, address: Option<&str>) -> String {
    let mut members = raft.members();
    members.retain(|m| m != id);
    let mut addresses: Vec<String> =
        raft.config().map_or_else(Vec::new, |c| c.split(' ').skip(2).filter(|p| p.split_once('=').is_some_and(|(i, _)| i != id)).map(str::to_owned).collect());
    if let Some(address) = address {
        members.push(id.to_string());
        members.sort();
        addresses.push(format!("{id}={address}"));
    }
    addresses.insert(0, format!("CF {}", members.join(",")));
    addresses.join(" ")
}

fn raft_seed(id: &str) -> u64 {
    id.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3))
}

trait Stream: Read + Write {}
impl<T: Read + Write> Stream for T {}

fn connect(address: &str, tls: Option<&Tls>) -> io::Result<Box<dyn Stream>> {
    // A name may have several addresses (localhost: ::1 and 127.0.0.1): try each.
    let mut last = io::Error::new(io::ErrorKind::NotFound, "unknown host");
    let tcp = address
        .to_socket_addrs()?
        .find_map(|socket| TcpStream::connect_timeout(&socket, Duration::from_millis(250)).map_err(|e| last = e).ok())
        .ok_or(last)?;
    tcp.set_nodelay(true)?;
    tcp.set_write_timeout(Some(Duration::from_secs(2)))?;
    tcp.set_read_timeout(Some(Duration::from_secs(2)))?; // for the TLS handshake
    let Some(tls) = tls else { return Ok(Box::new(tcp)) };
    let host = address.rsplit_once(':').map_or(address, |(host, _)| host).trim_matches(['[', ']']);
    let name = ServerName::try_from(host.to_string()).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    let session = rustls::ClientConnection::new(Arc::clone(&tls.client), name).map_err(io::Error::other)?;
    Ok(Box::new(rustls::StreamOwned::new(session, tcp)))
}

fn send_loop(address: &str, hello: &str, tls: Option<&Tls>, receiver: &Receiver<Message>) {
    let mut link: Option<Box<dyn Stream>> = None;
    // Ends when the cluster is dropped.
    while let Ok(message) = receiver.recv() {
        if link.is_none() {
            link = connect(address, tls).and_then(|mut s| s.write_all(hello.as_bytes()).map(|()| s)).ok();
        }
        if let Some(stream) = link.as_mut() {
            if stream.write_all(raft::encode(&message).as_bytes()).and_then(|()| stream.flush()).is_err() {
                link = None;
            }
        }
    }
}

fn read_line(reader: &mut impl BufRead) -> io::Result<String> {
    let mut line = String::new();
    if reader.by_ref().take(MAX_LINE).read_line(&mut line)? == 0 || !line.ends_with('\n') {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    line.pop();
    Ok(line)
}

fn receive_loop(stream: TcpStream, token: &str, tls: Option<&Tls>, cluster: &Weak<Cluster>) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let timeouts = stream.try_clone()?;
    let stream: Box<dyn Stream> = match tls {
        None => Box::new(stream),
        Some(tls) => Box::new(rustls::StreamOwned::new(rustls::ServerConnection::new(Arc::clone(&tls.server)).map_err(io::Error::other)?, stream)),
    };
    let mut reader = BufReader::new(stream);
    // Nothing longer than a greeting is read before the token.
    let mut hello = String::new();
    reader.by_ref().take(512).read_line(&mut hello)?;
    let words: Vec<&str> = hello.trim_end().split(' ').collect();
    let ["HELLO", from, sent, implementation, ref channel @ ..] = words[..] else { return Ok(()) };
    // Any node with the token (and the certificate): members change while the cluster runs.
    if !equal_ct(sent.as_bytes(), token.as_bytes()) || !is_node_name(from) {
        return Ok(());
    }
    let from = from.to_string();
    let Some(node) = cluster.upgrade() else { return Ok(()) };
    let Some(target) = node.target(channel) else { return Ok(()) };
    let in_group = !Arc::ptr_eq(&node, &target);
    drop(node);
    let (main, cluster) = (cluster, Arc::downgrade(&target));
    drop(target);
    if let Some(cluster) = main.upgrade() {
        let mut inner = cluster.inner.lock().unwrap();
        // A portable .NET node applies the same commands as this server.
        if implementation == "rust" || implementation == "dotnet-portable" {
            inner.foreign.remove(&from);
        } else {
            inner.foreign.insert(from.clone());
        }
    }
    timeouts.set_read_timeout(None)?;
    loop {
        let message = raft::decode(|| read_line(&mut reader))?;
        let Some(cluster) = cluster.upgrade() else { return Ok(()) };
        // A removed node is not told that it is gone: a group stops following it, and elects another leader.
        if in_group && matches!(message, Message::Append { .. } | Message::Snapshot { .. } | Message::TimeoutNow { .. }) {
            let Some(node) = main.upgrade() else { return Ok(()) };
            if !node.members().contains(&from) {
                continue;
            }
        }
        cluster.receive(&from, message);
    }
}
