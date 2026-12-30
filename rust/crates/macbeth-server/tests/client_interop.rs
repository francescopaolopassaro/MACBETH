//! Runs the real macbeth-server binary and drives it with the macbeth-client crate.

use macbeth_client::{with_retry, Client};
use macbeth_core::spill::SpillingPublisher;
use std::io::{Read, Write};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

struct Server {
    child: Child,
    addr: String,
    /// Holds the data directory and the files the server keeps beside it (`data.queues`, `data.groups`, ...).
    root: std::path::PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn start(port: u16, tag: &str) -> Server {
    // Process ids are reused: everything of an earlier run with the same id must go.
    let root = std::env::temp_dir().join(format!("macbeth-client-interop-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let data = root.join("data");
    let child = Command::new(env!("CARGO_BIN_EXE_macbeth-server"))
        .args(["--data", data.to_str().unwrap(), "--port", &port.to_string(), "--bind", "127.0.0.1", "--mqtt-port", "0"])
        .spawn()
        .expect("start macbeth-server");
    Server { child, addr: format!("127.0.0.1:{port}"), root }
}

fn connect_when_ready(addr: &str) -> Client {
    for _ in 0..100 {
        if let Ok(c) = Client::connect(addr) {
            return c;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("server did not start on {addr}");
}

#[test]
fn log_and_queue_round_trip_with_the_rust_client() {
    let server = start(18851, "round");
    let mut c = connect_when_ready(&server.addr);
    c.ping().unwrap();

    let offset = c.publish("sensors/room1", b"21.5").unwrap();
    let records = c.read(offset, 10).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1, "sensors/room1");
    assert_eq!(records[0].2, b"21.5");

    assert!(c.create_queue("orders", 3, 30_000).unwrap());
    assert!(!c.create_queue("orders", 3, 30_000).unwrap());
    c.queue_enqueue("orders", "orders/created", b"order-1").unwrap();

    let first = c.queue_dequeue("orders", 1).unwrap().remove(0);
    assert_eq!(first.attempt, 1);
    assert!(c.queue_nack("orders", &first.token, 0).unwrap());

    let second = c.queue_dequeue("orders", 1).unwrap().remove(0);
    assert_eq!(second.attempt, 2);
    assert_eq!(second.message.payload, b"order-1");
    assert!(c.queue_ack("orders", &second.token).unwrap());
    assert!(!c.queue_ack("orders", &second.token).unwrap());

    let stats = c.queue_stats("orders").unwrap();
    assert_eq!(stats.ready + stats.leased + stats.delayed, 0);
}

#[test]
fn retry_waits_for_a_server_that_starts_late_and_overflow_is_refused_when_full() {
    // Nothing listens on this port yet: connecting fails, and the overflow path must take the message.
    let port = 18852;
    let addr = format!("127.0.0.1:{port}");
    let mut publisher = SpillingPublisher::new(1).unwrap();

    // With no server, the first publish spills (overflow is still a queue on this server, so it fails too).
    let first = macbeth_client::publish_with_overflow(&mut publisher, &addr, "orders", "overflow", "orders/created", b"x");
    assert!(first.is_err(), "no server means the publish cannot be delivered");

    // Start the server late: retry must find it.
    let server = start(port, "late");
    let delivered = with_retry(20, Duration::from_millis(20), Duration::from_millis(100), |_| {
        let mut c = Client::connect(&server.addr)?;
        c.create_queue("orders", 3, 30_000).map(|_| ())
    });
    assert!(delivered.is_ok());

    let mut c = connect_when_ready(&server.addr);
    c.create_queue("overflow", 3, 30_000).unwrap();
    let sent = macbeth_client::publish_with_overflow(&mut publisher, &addr, "orders", "overflow", "orders/created", b"y").unwrap();
    assert!(sent, "a live server takes the message directly");
    assert_eq!(c.queue_stats("orders").unwrap().ready, 1);

}

#[test]
fn partitions_and_consumer_groups_with_the_rust_client() {
    let server = start(18853, "partitions");
    let mut c = connect_when_ready(&server.addr);
    c.partition_create("orders", 4).unwrap();
    let first = c.partition_publish("orders", Some("device-7"), b"v1", Some(("p1", 1))).unwrap();
    assert!(!first.duplicate);
    assert!(c.partition_publish("orders", Some("device-7"), b"v1", Some(("p1", 1))).unwrap().duplicate);

    let a = c.group_join("orders", "billing", "a", 30_000).unwrap();
    assert_eq!(a.partitions, vec![0, 1, 2, 3]);
    let record = c.group_poll("orders", "billing", "a", a.generation, 10).unwrap().remove(0);
    assert_eq!((record.key.as_deref(), record.payload.as_slice()), (Some("device-7"), b"v1".as_slice()));
    c.group_commit_partition("orders", "billing", "a", a.generation, record.partition, record.offset + 1).unwrap();
    assert!(c.group_poll("orders", "billing", "a", a.generation, 10).unwrap().is_empty());

    c.group_join("orders", "billing", "b", 30_000).unwrap();
    assert!(c.group_poll("orders", "billing", "a", a.generation, 10).is_err(), "old generation");
    assert_eq!(c.group_heartbeat("orders", "billing", "a").unwrap().partitions, vec![0, 1]);
    c.group_leave("orders", "billing", "b").unwrap();
    let a = c.group_heartbeat("orders", "billing", "a").unwrap();
    assert_eq!(a.partitions.len(), 4);

    let mut transaction = macbeth_client::Transaction::default();
    transaction.publish("audit", b"a").publish_to_topic("orders", Some("device-7"), b"v2").commit_offset(
        "orders", "billing", "a", a.generation, record.partition, record.offset + 2,
    );
    assert!(c.commit_transaction(&transaction, Some(("t1", 1))).is_err(), "offset past the end");
    let mut transaction = macbeth_client::Transaction::default();
    transaction.publish("audit", b"a").publish_to_topic("orders", Some("device-7"), b"v2");
    let done = c.commit_transaction(&transaction, Some(("t1", 1))).unwrap();
    assert_eq!(done.partitioned, vec![(record.partition, record.offset + 1)]);
    assert!(c.commit_transaction(&transaction, Some(("t1", 1))).unwrap().duplicate);

    c.partition_grow("orders", 6).unwrap();
    assert!(c.partition_grow("orders", 2).is_err());
    let a = c.group_heartbeat("orders", "billing", "a").unwrap();
    assert_eq!(a.partitions.len(), 6);
    // Long polling: nothing to read, so the server holds the request for the wait.
    c.create_queue("slow", 5, 30_000).unwrap();
    let started = Instant::now();
    assert!(c.queue_dequeue_wait("slow", 1, Duration::from_millis(300)).unwrap().is_empty());
    assert!(started.elapsed() >= Duration::from_millis(300));
}

#[test]
fn metrics_are_served_and_need_the_token() {
    let dir = std::env::temp_dir().join(format!("macbeth-metrics-http-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("token"), "line-token-0123456789").unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_macbeth-server"))
        .args(["--port", "18857", "--metrics-port", "18858", "--data"])
        .arg(dir.join("data"))
        .arg("--token-file")
        .arg(dir.join("token"))
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let server = Server { child, addr: "127.0.0.1:18857".into(), root: dir.clone() };
    let get = |headers: &str| {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut stream = loop {
            match std::net::TcpStream::connect("127.0.0.1:18858") {
                Ok(s) => break s,
                Err(e) if Instant::now() > deadline => panic!("{e}"),
                Err(_) => std::thread::sleep(Duration::from_millis(50)),
            }
        };
        write!(stream, "GET /metrics HTTP/1.1\r\n{headers}\r\n").unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer
    };
    assert!(get("").starts_with("HTTP/1.1 401"));
    assert!(get("Authorization: Bearer wrong\r\n").starts_with("HTTP/1.1 401"));
    let answer = get("Authorization: Bearer line-token-0123456789\r\n");
    assert!(answer.starts_with("HTTP/1.1 200") && answer.contains("macbeth_log_next_offset 0"), "{answer}");
    drop(server);
}

#[test]
fn the_rust_client_speaks_tls_with_a_client_certificate_and_a_token() {
    macro_rules! fixture {
        ($name:literal) => {
            (concat!(env!("CARGO_MANIFEST_DIR"), "/../../../tests/fixtures/tls/", $name), include_bytes!(concat!("../../../../tests/fixtures/tls/", $name)).as_slice())
        };
    }
    let (ca_path, ca) = fixture!("ca.pem");
    let (cert_path, _) = fixture!("server.pem");
    let (key_path, _) = fixture!("server-key.pem");
    let (_, client_cert) = fixture!("client.pem");
    let (_, client_key) = fixture!("client-key.pem");
    let root = std::env::temp_dir().join(format!("macbeth-client-interop-tls-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let data = root.join("data");
    let token = "rust-tls-token-0123456789";
    let child = Command::new(env!("CARGO_BIN_EXE_macbeth-server"))
        .args(["--data", data.to_str().unwrap(), "--port", "18854", "--mqtt-port", "0"])
        .args(["--tls-cert", cert_path, "--tls-key", key_path, "--client-ca", ca_path])
        .env("MACBETH_TOKEN", token)
        .spawn()
        .expect("start macbeth-server");
    let _server = Server { child, addr: "127.0.0.1:18854".into(), root };

    let config = macbeth_client::tls_config(ca, Some((client_cert, client_key))).unwrap();
    let mut client = None;
    for _ in 0..100 {
        match Client::connect_tls("127.0.0.1:18854", "localhost", config.clone(), Some(token)) {
            Ok(c) => {
                client = Some(c);
                break;
            }
            Err(_) => std::thread::sleep(Duration::from_millis(50)),
        }
    }
    let mut client = client.expect("TLS connection");
    let offset = client.publish("secure/a", b"secret").unwrap();
    assert_eq!(client.read(offset, 1).unwrap()[0].2, b"secret");

    assert!(Client::connect_tls("127.0.0.1:18854", "localhost", config, Some("wrong-token-0123456789")).is_err());
    let anonymous = macbeth_client::tls_config(ca, None).unwrap();
    assert!(Client::connect_tls("127.0.0.1:18854", "localhost", anonymous, Some(token)).is_err(), "a client certificate is required");
}

/// Three real server processes with mutual TLS: publishes go to the leader, every node gets them, and killing the
/// leader makes another one take over without losing anything acknowledged.
#[test]
fn a_cluster_of_three_replicates_and_fails_over() {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpStream;

    fn ask(port: u16, line: &str) -> Vec<String> {
        let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) else { return vec![] };
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        writeln!(stream, "{line}").unwrap();
        let mut lines = Vec::new();
        for reply in BufReader::new(stream).lines() {
            let Ok(reply) = reply else { break };
            let last = !line.starts_with("READ") || reply == "END" || reply.starts_with("ERR");
            lines.push(reply);
            if last {
                break;
            }
        }
        lines
    }

    fn wait<T>(what: &str, mut check: impl FnMut() -> Option<T>) -> T {
        let until = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(value) = check() {
                return value;
            }
            assert!(Instant::now() < until, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    const PORTS: [u16; 3] = [19201, 19202, 19203];
    const RAFT: [u16; 3] = [19204, 19205, 19206];
    const NEW_PORT: u16 = 19207;
    const NEW_RAFT: u16 = 19208;
    let fixtures = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../tests/fixtures/tls");
    let pem = |name: &str| fixtures.join(name).to_string_lossy().into_owned();
    let root = std::env::temp_dir().join(format!("macbeth-cluster-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let spawn = |i: usize| {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_macbeth-server"));
        command.args(["--data", &root.join(format!("n{i}")).to_string_lossy(), "--port", &PORTS[i].to_string(), "--mqtt-port", "0"]);
        command.args(["--cluster-id", &format!("n{i}"), "--cluster-listen", &format!("127.0.0.1:{}", RAFT[i])]);
        for other in (0..3).filter(|o| *o != i) {
            command.args(["--cluster-peer", &format!("n{other}=localhost:{}", RAFT[other])]);
        }
        command.args(["--cluster-tls-ca", &pem("ca.pem"), "--cluster-tls-cert", &pem("server.pem"), "--cluster-tls-key", &pem("server-key.pem")]);
        command.args(["--cluster-tls-client-cert", &pem("client.pem"), "--cluster-tls-client-key", &pem("client-key.pem")]);
        command.env("MACBETH_CLUSTER_TOKEN", "cluster-token-0123456789").stdout(std::process::Stdio::null());
        // Snapshots very often, so that restarts and the lagging node below go through them.
        command.args(["--cluster-snapshot-entries", "8"]);
        // Small segments and size retention, so that the leader trims the logs during the test.
        command.args(["--segment-megabytes", "1", "--retention-megabytes", "1", "--retention-check-seconds", "1"]);
        command.spawn().unwrap()
    };
    struct Nodes([Option<std::process::Child>; 3]);
    impl Drop for Nodes {
        fn drop(&mut self) {
            for child in self.0.iter_mut().flatten() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
    let mut nodes = Nodes([Some(spawn(0)), Some(spawn(1)), Some(spawn(2))]);
    let leader = |skip: Option<usize>| {
        (0..3).filter(|i| Some(*i) != skip).find(|&i| ask(PORTS[i], "CLUSTER").first().is_some_and(|r| r.contains(" leader ")))
    };

    let first = wait("a leader", || leader(None));
    let follower = (first + 1) % 3;
    assert!(wait("a known leader", || ask(PORTS[follower], "PUB t aGk=").pop().filter(|r| !r.ends_with(" -"))).starts_with("ERR not leader n"));
    assert_eq!(ask(PORTS[first], "PUB t/a b25l"), ["OK 0"]);
    // Long polling on a follower answers at once: waiting there would be for nothing.
    assert_eq!(ask(PORTS[first], "QCREATE empty 5 1000"), ["OK created"]);
    wait("the empty queue", || ask(PORTS[follower], "QSTATS empty").pop().filter(|r| r.starts_with("STATS ")));
    let started = Instant::now();
    assert!(ask(PORTS[follower], "QDEQ empty 1 4000")[0].starts_with("ERR not leader n"));
    assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
    assert_eq!(ask(PORTS[first], "COMPACT"), ["ERR not available in cluster mode"]);
    // Queues, exchanges, partitioned topics, offsets and transactions: everything below must survive the leader.
    let one = |port: u16, line: &str| ask(port, line).join(" | ");
    assert_eq!(one(PORTS[first], "QCREATE jobs 5 600000"), "OK created");
    assert_eq!(one(PORTS[first], "XDECLARE ev fanout"), "OK");
    assert_eq!(one(PORTS[first], "XBIND ev jobs x"), "OK");
    assert_eq!(one(PORTS[first], "XPUB ev k am9iMQ=="), "OK 1");
    assert_eq!(one(PORTS[first], "QPUB jobs t am9iMg== 9"), "OK 1");
    let lease = ask(PORTS[first], "QDEQ jobs 1");
    let token = lease[0].split(' ').nth(1).unwrap().to_string();
    assert_eq!(one(PORTS[first], "PCREATE orders 2"), "OK 2");
    let stored = one(PORTS[first], "PPUB orders azE= b25l p1 1");
    assert!(stored.starts_with("OK "), "{stored}");
    assert!(one(PORTS[first], "PPUB orders azE= b25l p1 1").starts_with("DUP "), "the sequence is remembered");
    let joined = one(PORTS[first], "PJOIN orders g m1 600000");
    let generation = joined.split(' ').nth(1).unwrap().to_string();
    let partition = stored.split(' ').nth(1).unwrap().to_string();
    assert_eq!(one(PORTS[first], &format!("PCOMMIT orders g m1 {generation} {partition} 1")), "OK");
    let transaction = |port: u16, sequence: u64| {
        let mut c = macbeth_client::Client::connect(&format!("127.0.0.1:{port}")).unwrap();
        let mut t = macbeth_client::Transaction::default();
        t.publish_to_topic("orders", Some("k1"), b"two");
        c.commit_transaction(&t, Some(("tx", sequence))).unwrap()
    };
    assert!(!transaction(PORTS[first], 1).duplicate);
    for port in PORTS {
        wait("replication", || (ask(port, "READ 0 10").len() == 2).then_some(()));
    }

    let mut killed = nodes.0[first].take().unwrap();
    killed.kill().unwrap();
    killed.wait().unwrap();
    let second = wait("a new leader", || leader(Some(first)));
    assert_eq!(one(PORTS[second], "PGROW orders 3"), "OK 3");
    assert_eq!(ask(PORTS[second], "PUB t/b dHdv"), ["OK 1"]);

    // The queue kept its state: one message leased (its token still works), one ready.
    assert_eq!(one(PORTS[second], "QSTATS jobs"), "STATS ready=1 delayed=0 leased=1 dead=0");
    assert_eq!(one(PORTS[second], &format!("QACK jobs {token}")), "OK 1");
    assert!(one(PORTS[second], "QDEQ jobs 1").contains("am9iMQ=="));
    assert_eq!(one(PORTS[second], "XPUB ev k am9iMw=="), "OK 1");
    // The partitioned topic, the producer sequences and the committed offsets too.
    assert!(one(PORTS[second], "PPUB orders azE= b25l p1 1").starts_with("DUP "));
    assert!(transaction(PORTS[second], 1).duplicate);
    assert_eq!(one(PORTS[second], "PLAG orders g"), "OK 1");

    // The old leader comes back as a follower and catches up, at the same offsets.
    nodes.0[first] = Some(spawn(first));
    let expected = ask(PORTS[second], "READ 0 10");
    assert_eq!(expected.len(), 3);
    wait("catching up", || (ask(PORTS[first], "READ 0 10") == expected).then_some(()));
    // Rebuilt from the replicated log after the restart.
    let stats = one(PORTS[second], "QSTATS jobs");
    wait("the queue on the restarted node", || (one(PORTS[first], "QSTATS jobs") == stats).then_some(()));
    wait("the offsets on the restarted node", || (one(PORTS[first], "PLAG orders g") == "OK 1").then_some(()));

    // A node that lost its disk gets the state from the leader: its log no longer starts at the beginning.
    let log_of = |i: usize| std::fs::read_to_string(root.join(format!("n{i}.raft")).join("raft.log")).unwrap_or_default();
    wait("a shortened log", || log_of(second).starts_with("B ").then_some(()));
    let lost = (0..3).find(|i| *i != second).unwrap();
    let mut killed = nodes.0[lost].take().unwrap();
    killed.kill().unwrap();
    killed.wait().unwrap();
    for entry in std::fs::read_dir(&root).unwrap().map(Result::unwrap) {
        if entry.file_name().to_string_lossy().starts_with(&format!("n{lost}")) {
            let path = entry.path();
            if path.is_dir() { std::fs::remove_dir_all(path) } else { std::fs::remove_file(path) }.unwrap();
        }
    }
    let mut client = macbeth_client::Client::connect(&format!("127.0.0.1:{}", PORTS[second])).unwrap();
    for i in 0..1300 {
        client.publish("bulk/a", format!("m{i}").as_bytes()).unwrap(); // more than one chunk
    }
    assert_eq!(one(PORTS[second], "GCOMMIT readers 7"), "OK 7");
    let last = ask(PORTS[second], "READ 1298 10");
    assert!(last.len() > 1, "{last:?}");

    let snapshot_of = |i: usize| std::fs::read_to_string(root.join(format!("n{i}.raft")).join("raft.snapshot")).unwrap_or_default();
    nodes.0[lost] = Some(spawn(lost));
    wait("the main log", || (ask(PORTS[lost], "READ 1298 10") == last).then_some(()));
    assert_eq!(ask(PORTS[lost], "READ 0 3"), ask(PORTS[second], "READ 0 3"));
    let stats = one(PORTS[second], "QSTATS jobs");
    wait("the queue", || (one(PORTS[lost], "QSTATS jobs") == stats).then_some(()));
    wait("the partition offsets", || (one(PORTS[lost], "PLAG orders g") == one(PORTS[second], "PLAG orders g")).then_some(()));
    wait("the group offsets", || (one(PORTS[lost], "GLAG readers") == one(PORTS[second], "GLAG readers")).then_some(()));
    assert!(snapshot_of(lost).starts_with("SNAP "), "it received one");
    // Retention: the leader decides where the log starts, every node follows, the files go.
    for i in 0..300 {
        client.publish("bulk/big", &vec![b'x'; 10_000 + i]).unwrap();
    }
    let segments = |i: usize| std::fs::read_dir(root.join(format!("n{i}"))).unwrap().filter(|e| e.as_ref().unwrap().path().extension().is_some_and(|x| x == "log")).count();
    let first_stored = |port: u16| ask(port, "READ 0 1").first().and_then(|l| l.split(' ').next()?.parse::<i64>().ok());
    let start = wait("a trimmed log", || first_stored(PORTS[second]).filter(|&offset| offset > 1302));
    for port in PORTS {
        wait("the same start everywhere", || (first_stored(port) == Some(start)).then_some(()));
    }
    for i in 0..3 {
        wait("old segments gone", || (segments(i) <= 2).then_some(()));
    }
    // A node without data joins a log that no longer starts at 0.
    let mut killed = nodes.0[lost].take().unwrap();
    killed.kill().unwrap();
    killed.wait().unwrap();
    for entry in std::fs::read_dir(&root).unwrap().map(Result::unwrap) {
        if entry.file_name().to_string_lossy().starts_with(&format!("n{lost}")) {
            let path = entry.path();
            if path.is_dir() { std::fs::remove_dir_all(path) } else { std::fs::remove_file(path) }.unwrap();
        }
    }
    for _ in 0..20 {
        client.publish("bulk/after", b"after").unwrap(); // enough for the leader to drop what the node would need
    }
    nodes.0[lost] = Some(spawn(lost));
    let end = ask(PORTS[second], "READ 1610 100");
    assert!(end.len() > 1);
    wait("the trimmed main log", || (first_stored(PORTS[lost]) == Some(start) && ask(PORTS[lost], "READ 1610 100") == end).then_some(()));
    // And it works as a member: the cluster goes on with it when another node stops.
    let mut killed = nodes.0[second].take().unwrap();
    killed.kill().unwrap();
    killed.wait().unwrap();
    let third = wait("a third leader", || leader(Some(second)));
    assert_eq!(one(PORTS[third], "XPUB ev k am9iNA=="), "OK 1");
    assert!(one(PORTS[third], "PPUB orders azE= b25l p1 1").starts_with("DUP "), "producer sequences came with the snapshot");

    // Membership changes while the cluster runs: a fourth node takes the place of the one that stopped.
    let spawn_joining = || {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_macbeth-server"));
        command.args(["--data", &root.join("n3").to_string_lossy(), "--port", &NEW_PORT.to_string(), "--mqtt-port", "0", "--cluster-join"]);
        command.args(["--cluster-id", "n3", "--cluster-listen", &format!("127.0.0.1:{NEW_RAFT}")]);
        for other in 0..3 {
            command.args(["--cluster-peer", &format!("n{other}=localhost:{}", RAFT[other])]);
        }
        command.args(["--cluster-tls-ca", &pem("ca.pem"), "--cluster-tls-cert", &pem("server.pem"), "--cluster-tls-key", &pem("server-key.pem")]);
        command.args(["--cluster-tls-client-cert", &pem("client.pem"), "--cluster-tls-client-key", &pem("client-key.pem")]);
        command.env("MACBETH_CLUSTER_TOKEN", "cluster-token-0123456789").stdout(std::process::Stdio::null());
        command.args(["--cluster-snapshot-entries", "8"]);
        command.spawn().unwrap()
    };
    let mut fourth = Nodes([Some(spawn_joining()), None, None]);
    wait("the fourth node", || ask(NEW_PORT, "CLUSTER").pop());
    let gone = second;
    let all = |names: &[usize]| format!("OK {}", names.iter().map(|i| format!("n{i}")).collect::<Vec<_>>().join(","));
    assert_eq!(one(PORTS[third], &format!("CLUSTER ADD n3 localhost:{NEW_RAFT}")), "OK");
    assert_eq!(one(PORTS[third], "CLUSTER MEMBERS"), all(&[0, 1, 2, 3]));
    assert_eq!(one(PORTS[third], &format!("CLUSTER REMOVE n{gone}")), "OK");
    let other = (0..3).find(|i| *i != gone && *i != third).unwrap();
    let mut members = vec![third, other, 3];
    members.sort_unstable();
    for port in [PORTS[third], PORTS[other], NEW_PORT] {
        wait("the new membership everywhere", || (one(port, "CLUSTER MEMBERS") == all(&members)).then_some(()));
    }
    wait("the data on the new node", || (ask(NEW_PORT, "READ 1610 100") == ask(PORTS[third], "READ 1610 100")).then_some(()));
    // The new node counts: with it, the cluster survives the loss of another one.
    let mut killed = nodes.0[other].take().unwrap();
    killed.kill().unwrap();
    killed.wait().unwrap();
    assert!(ask(PORTS[third], "PUB t/last b2s=")[0].starts_with("OK "));
    // The leader can remove itself; restarted nodes remember the membership.
    let mut restarted = nodes.0[third].take().unwrap();
    restarted.kill().unwrap();
    restarted.wait().unwrap();
    nodes.0[third] = Some(spawn(third));
    nodes.0[other] = Some(spawn(other));
    let ports = [(third, PORTS[third]), (other, PORTS[other]), (3, NEW_PORT)];
    let (chief, port) = wait("a leader again", || ports.into_iter().find(|(_, p)| ask(*p, "CLUSTER").first().is_some_and(|r| r.contains(" leader "))));
    assert_eq!(one(port, "CLUSTER MEMBERS"), all(&members));
    assert_eq!(one(port, &format!("CLUSTER REMOVE n{chief}")), "OK");
    let remaining: Vec<usize> = members.iter().copied().filter(|m| *m != chief).collect();
    let next = wait("a leader among the others", || {
        ports.into_iter().filter(|(i, _)| *i != chief).find(|(_, p)| ask(*p, "CLUSTER").first().is_some_and(|r| r.contains(" leader ")))
    });
    assert_eq!(one(next.1, "CLUSTER MEMBERS"), all(&remaining));
    assert!(ask(next.1, "PUB t/two b2s=")[0].starts_with("OK "));
    drop(fourth.0[0].take().map(|mut c| {
        let _ = c.kill();
        c.wait()
    }));
    drop(nodes);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn partition_groups_share_the_leadership_and_lose_nothing() {
    use std::io::{BufRead, BufReader};
    const PORTS: [u16; 4] = [18871, 18872, 18873, 18874];
    const RAFT: [u16; 4] = [19221, 19222, 19223, 19224];

    fn ask(port: u16, line: &str) -> Option<Vec<String>> {
        let stream = std::net::TcpStream::connect(("127.0.0.1", port)).ok()?;
        stream.set_read_timeout(Some(Duration::from_secs(8))).ok()?;
        let mut reader = BufReader::new(stream.try_clone().ok()?);
        writeln!(&stream, "{line}").ok()?;
        let mut replies = Vec::new();
        loop {
            let mut reply = String::new();
            if reader.read_line(&mut reply).ok()? == 0 {
                return None;
            }
            replies.push(reply.trim_end().to_string());
            // Only PPOLL answers with more than one line.
            if !line.starts_with("PPOLL") || replies.last().is_some_and(|r| r == "END" || r.starts_with("ERR")) {
                return Some(replies);
            }
        }
    }
    fn one(port: u16, line: &str) -> String {
        ask(port, line).map_or_else(String::new, |r| r.join("\n"))
    }
    fn wait<T>(what: &str, mut check: impl FnMut() -> Option<T>) -> T {
        let until = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(value) = check() {
                return value;
            }
            assert!(Instant::now() < until, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    struct Nodes {
        root: std::path::PathBuf,
        children: [Option<Child>; 4],
    }
    impl Nodes {
        fn start(&mut self, i: usize) {
            let mut command = Command::new(env!("CARGO_BIN_EXE_macbeth-server"));
            command.args(["--data", &self.root.join(format!("n{i}")).to_string_lossy(), "--port", &PORTS[i].to_string(), "--mqtt-port", "0"]);
            command.args(["--cluster-id", &format!("n{i}"), "--cluster-listen", &format!("127.0.0.1:{}", RAFT[i])]);
            for other in (0..3).filter(|o| *o != i) {
                command.args(["--cluster-peer", &format!("n{other}=localhost:{}", RAFT[other])]);
            }
            if i == 3 {
                command.arg("--cluster-join");
            }
            command.args(["--cluster-snapshot-entries", "16", "--cluster-partition-groups", "3"]);
            command.env("MACBETH_CLUSTER_TOKEN", "cluster-token-0123456789").stdout(std::process::Stdio::null());
            self.children[i] = Some(command.spawn().expect("start macbeth-server"));
        }
        fn stop(&mut self, i: usize) {
            if let Some(mut child) = self.children[i].take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        fn alive(&self) -> Vec<usize> {
            (0..4).filter(|i| self.children[*i].is_some()).collect()
        }
    }
    impl Drop for Nodes {
        fn drop(&mut self) {
            (0..4).for_each(|i| self.stop(i));
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    let root = std::env::temp_dir().join(format!("macbeth-groups-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let mut nodes = Nodes { root, children: [None, None, None, None] };
    (0..3).for_each(|i| nodes.start(i));

    let leader = |nodes: &Nodes| {
        wait("a leader", || nodes.alive().into_iter().find(|i| one(PORTS[*i], "CLUSTER").split(' ').nth(2) == Some("leader")))
    };
    let first = leader(&nodes);
    wait("the topic", || (one(PORTS[first], "PCREATE orders 6") == "OK 6").then_some(()));

    // A publish goes to the node that leads the partition; any of them may be asked.
    let publish = |nodes: &Nodes, from: u32, count: u32| {
        for m in from..from + count {
            let key = macbeth_b64(format!("key{}", m % 12).as_bytes());
            wait("a publish", || nodes.alive().into_iter().any(|i| one(PORTS[i], &format!("PPUB orders {key} aGk= producer {}", m + 1)).starts_with("OK ")).then_some(()));
        }
    };
    // A group that never read lags by every record its node holds.
    let everywhere = |nodes: &Nodes, total: u32| {
        wait(&format!("{total} records on every node"), || {
            nodes.alive().into_iter().all(|i| one(PORTS[i], "PLAG orders nobody") == format!("OK {total}")).then_some(())
        });
    };
    let spread = |_: &Nodes, i: usize| one(PORTS[i], "CLUSTER PARTITIONS orders").strip_prefix("OK ").map(|l| l.split(',').map(str::to_string).collect::<Vec<_>>());
    wait("leaders spread", || {
        let leaders = spread(&nodes, 0)?;
        let mut distinct: Vec<&String> = leaders.iter().filter(|l| *l != "-").collect();
        distinct.sort();
        distinct.dedup();
        (distinct.len() == 3).then_some(())
    });
    publish(&nodes, 0, 60);
    everywhere(&nodes, 60);
    // A retry is not stored twice.
    let key = macbeth_b64(b"key11");
    wait("the duplicate", || nodes.alive().into_iter().any(|i| one(PORTS[i], &format!("PPUB orders {key} aGk= producer 60")).starts_with("DUP ")).then_some(()));

    // Consumer groups stay with the leader of the cluster; a transaction cannot span partition leaders.
    let meta = leader(&nodes);
    let joined = wait("join", || one(PORTS[meta], "PJOIN orders g m1").strip_prefix("OK ").map(str::to_string));
    let generation = joined.split(' ').next().unwrap().to_string();
    wait("poll", || (ask(PORTS[meta], &format!("PPOLL orders g m1 {generation} 1000"))?.len() == 61).then_some(()));

    // A node away: its groups elect others, and it catches up.
    nodes.stop(1);
    publish(&nodes, 100, 60);
    everywhere(&nodes, 120);
    nodes.start(1);
    everywhere(&nodes, 120);

    // A node added to the cluster gets every group, with the records.
    nodes.start(3);
    wait("the new member", || nodes.alive().into_iter().any(|i| one(PORTS[i], &format!("CLUSTER ADD n3 localhost:{}", RAFT[3])) == "OK").then_some(()));
    everywhere(&nodes, 120);
    publish(&nodes, 200, 30);
    everywhere(&nodes, 150);

    // All stopped and started again.
    (0..4).for_each(|i| nodes.stop(i));
    (0..4).for_each(|i| nodes.start(i));
    everywhere(&nodes, 150);

    // A removed node leaves every group; the others go on.
    wait("removal", || nodes.alive().into_iter().any(|i| one(PORTS[i], "CLUSTER REMOVE n2") == "OK").then_some(()));
    wait("the groups without it", || spread(&nodes, 0).filter(|l| l.iter().all(|l| l != "n2" && l != "-")).map(|_: Vec<String>| ()));
    nodes.stop(2);
    publish(&nodes, 300, 30);
    everywhere(&nodes, 180);
}

fn macbeth_b64(data: &[u8]) -> String {
    const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let n = chunk.iter().enumerate().fold(0u32, |n, (i, b)| n | u32::from(*b) << (16 - 8 * i));
        (0..4).for_each(|i| out.push(if i <= chunk.len() { TABLE[(n >> (18 - 6 * i)) as usize & 63] as char } else { '=' }));
    }
    out
}

#[test]
fn partition_groups_apply_the_retention() {
    use std::io::{BufRead, BufReader};
    let root = std::env::temp_dir().join(format!("macbeth-groups-retention-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_macbeth-server"))
        .args(["--data", &root.join("data").to_string_lossy(), "--port", "18875", "--mqtt-port", "0"])
        .args(["--cluster-id", "solo", "--cluster-listen", "127.0.0.1:19225", "--cluster-partition-groups", "2"])
        .args(["--retention-megabytes", "1", "--segment-megabytes", "1", "--retention-check-seconds", "1"])
        .env("MACBETH_CLUSTER_TOKEN", "cluster-token-0123456789")
        .stdout(std::process::Stdio::null())
        .spawn()
        .expect("start macbeth-server");
    let server = Server { child, addr: "127.0.0.1:18875".to_string(), root };
    drop(connect_when_ready(&server.addr));
    let ask = |line: &str| {
        let stream = std::net::TcpStream::connect(&server.addr).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(8))).unwrap();
        writeln!(&stream, "{line}").unwrap();
        let mut reply = String::new();
        BufReader::new(stream).read_line(&mut reply).unwrap();
        reply.trim_end().to_string()
    };
    let until = Instant::now() + Duration::from_secs(30);
    let retry = |check: &dyn Fn() -> bool| {
        while !check() {
            assert!(Instant::now() < until, "timed out");
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    retry(&|| ask("PCREATE big 1") == "OK 1");
    let payload = macbeth_b64(&[7u8; 48 * 1024]);
    for _ in 0..60 {
        retry(&|| ask(&format!("PPUB big - {payload}")).starts_with("OK 0 "));
    }
    // Whole segments beyond the limit go: a group that never read lags by less than what was published.
    retry(&|| ask("PLAG big g").strip_prefix("OK ").and_then(|n| n.parse::<u32>().ok()).is_some_and(|n| n > 0 && n < 45));

    // The number of groups decides where the records are: it cannot change.
    let data = server.root.join("data");
    let mut other = Command::new(env!("CARGO_BIN_EXE_macbeth-server"))
        .args(["--data", &data.to_string_lossy(), "--port", "18876", "--mqtt-port", "0"])
        .args(["--cluster-id", "solo", "--cluster-listen", "127.0.0.1:19226", "--cluster-partition-groups", "3"])
        .env("MACBETH_CLUSTER_TOKEN", "cluster-token-0123456789")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("start macbeth-server");
    let until = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = other.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= until {
            let _ = other.kill();
            panic!("a server with another number of groups started");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(!status.success());
}
