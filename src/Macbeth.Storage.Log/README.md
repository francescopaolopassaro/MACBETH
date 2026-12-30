# Macbeth.Storage.Log

**Append-only segmented log with CRC-32C, recovery, retention and compaction.**

The storage engine of MACBETH, usable on its own. The Rust crate `macbeth-log` reads and writes the same record format.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Storage.Log
```

Requires .NET 10.

## When to use it

You need a durable, replayable, ordered log inside your application and no broker.

## Features

- Segment files with offsets that are never reused.
- Every record is checked with CRC-32C; a torn tail is truncated when the log is opened.
- Retention by size and by age, compaction by key with tombstones.
- Lookup by offset or by timestamp; group commit to share disk flushes.

## Example

```csharp
using System.Text;
using Macbeth.Core;
using Macbeth.Storage.Log;

using var log = new PartitionLog("./data/partition-0");

long offset = log.Append(new MessageEnvelope(
    "sensors/room1/temp",
    Encoding.UTF8.GetBytes("21.5"),
    DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
    Key: "room1"));

foreach (var record in log.Read(fromOffset: 0, maxCount: 100))
    Console.WriteLine($"{record.Offset} {record.Envelope.Topic}");

log.Compact();                                                   // keeps the latest value of each key
log.ApplyRetention(maxTotalBytes: 512 * 1024 * 1024);            // drops whole old segments
```

## Limits

- One log is one ordered sequence. Partitioning and replication are done by the broker, not by this package.
- A directory must be opened by one process at a time.

## Related packages

- `Macbeth.Delivery`: queues, streams and exchanges on top of this log

## Project status

Version 0.1.0 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/storage-log.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
