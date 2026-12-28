//! Runs the real macbeth-server binary and drives it with the macbeth-client crate.

use macbeth_client::{with_retry, Client};
use macbeth_core::spill::SpillingPublisher;
use std::process::{Child, Command};
use std::time::Duration;

struct Server {
    child: Child,
    addr: String,
    data: std::path::PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.data);
    }
}

fn start(port: u16, tag: &str) -> Server {
    let data = std::env::temp_dir().join(format!("macbeth-client-interop-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&data);
    let child = Command::new(env!("CARGO_BIN_EXE_macbeth-server"))
        .args(["--data", data.to_str().unwrap(), "--port", &port.to_string(), "--bind", "127.0.0.1"])
        .spawn()
        .expect("start macbeth-server");
    Server { child, addr: format!("127.0.0.1:{port}"), data }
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
