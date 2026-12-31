# macbeth-log

**Append-only segmented log, byte-compatible with the .NET Macbeth.Storage.Log format.**

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
cargo add macbeth-log macbeth-core
```

Requires Rust 1.88 or later.

Standard library only. A segment written by .NET can be read by Rust and the other way round.

## Features

- Offsets assigned by the log and never reused.
- CRC-32C on every record; a torn tail is truncated when the log is opened.
- Retention by size and age, compaction by key, lookup by timestamp.
- Partitioned topics and consumer groups (`partitioned`, `groups`).

## Example

```rust
use macbeth_core::Envelope;
use macbeth_log::Log;

fn main() -> std::io::Result<()> {
    let mut log = Log::open("./data", 64 * 1024 * 1024)?;
    let offset = log.append(&Envelope::new("sensors/room1/temp", b"21.5".to_vec(), 1_700_000_000_000))?;
    log.sync()?;
    for record in log.read(offset, 100)? {
        println!("{} {}", record.offset, record.envelope.topic);
    }
    Ok(())
}
```

## Limits

- A directory must be opened by one process at a time.
- Call `sync` when a record must survive a power loss.

## Project status

Version 0.2.1 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/storage-log.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
