# macbeth-core

**Core types of MACBETH: envelope, topic matcher, record frame, work queue, ACL, password hashing and Raft.**

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
cargo add macbeth-core
```

Requires Rust 1.88 or later.

Standard library only, no third-party dependency.

## Modules

| Module | What it holds |
|---|---|
| `Envelope`, `frame`, `crc` | the message and the on-disk record, byte-compatible with .NET `Macbeth.Storage.Log` |
| `topic` | MQTT topic names and filters (`+`, `#`, `$` rules) |
| `queue` | work queue with leases, ACK, NACK, priorities, TTL and dead letters |
| `acl`, `password` | topic access control and PBKDF2 hashes |
| `raft` | the consensus algorithm used by the cluster |
| `resilience`, `spill` | retry with backoff and bounded overflow |
| `tenant` | tenant scoping of topics |

## Example

```rust
use macbeth_core::{decode_frame, encode_frame, matches, Envelope};

let envelope = Envelope::new("sensors/room1/temp", b"21.5".to_vec(), 1_700_000_000_000).with_key("room1");
let frame = encode_frame(42, &envelope).unwrap();
let (record, _length) = decode_frame(&frame).unwrap();
assert_eq!(record.offset, 42);
assert!(matches("sensors/+/temp", &record.envelope.topic));
```

## Limits

- The types here hold state in memory; persistence is in `macbeth-log` and `macbeth-server`.

## Project status

Version 0.2.0 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/rust.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
