# macbeth-client

**Client for a MACBETH server (.NET or Rust): publish, read, queues, exchanges, partitioned topics and transactions.**

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
cargo add macbeth-client
cargo add macbeth-client --features tls    # TLS and client certificates
```

Requires Rust 1.88 or later.

Speaks the line protocol over TCP. Without the `tls` feature it has no third-party dependency.

## Example

```rust
use macbeth_client::{Client, Result};

fn main() -> Result<()> {
    let mut client = Client::connect("127.0.0.1:1884")?;   // or Client::connect_with_token(address, token)
    client.publish("sensors/room1/temp", b"21.5")?;

    client.create_queue("jobs", 5, 30_000)?;               // 5 deliveries, 30 s lease
    client.queue_enqueue("jobs", "jobs/email", b"hello")?;
    for lease in client.queue_dequeue("jobs", 10)? {
        client.queue_ack("jobs", &lease.token)?;
    }
    Ok(())
}
```

`with_retry` and `publish_with_overflow` retry with backoff and keep messages in a bounded queue instead of dropping them.

## Limits

- One `Client` is one connection and is used by one thread at a time.
- Delivery is at least once.

## Project status

Version 0.1.0 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/rust.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
