# MACBETH roadmap

Goal: production software that surpasses RabbitMQ (queues, routing) and Kafka (partitioned replicated log). This file lists what is missing, in order. Nothing here is done until it is tested on .NET and Rust.

## Where it stands

Exchanges, group commit, partitioned topics with consumer groups and idempotent producers; transactions; append-only log with CRC, retention and compaction; work queues with priority, delayed retry and dead letters; consumer groups over one log; MQTT broker with persistent sessions and QoS 2; Raft replication of messages, queues, exchanges, partitions, offsets and transactions, with failover and snapshots. All on .NET and Rust. Publish throughput has been measured for MACBETH only (docs/manual/performance.html).

## Gap to Kafka

1. Online membership changes, and retention and compaction in a cluster (message logs grow without limit there; the replicated log itself is kept short by snapshots).
2. A leader per partition: today one leader takes all writes, so adding nodes does not add speed.
3. Cooperative (incremental) rebalancing: it is sticky but every member still has to take the new generation. MQTT bridge into partitions.
4. Batching and compression on the wire and on disk.

## Gap to RabbitMQ

1. AMQP 0-9-1, if existing clients must connect unchanged.
2. Push delivery with a prefetch limit on the line protocol and HTTP (today consumers ask, with long polling; MQTT pushes).
3. Message properties (headers travel in the routing key), per-queue TTL and length limits.
4. Management UI for the Rust server; latency and rate metrics on both.

## Parity between .NET and Rust

| Feature | .NET | Rust |
|---|---|---|
| HTTP admin API, secrets, tenants | yes | no |
| Line protocol (bulk, groups, queues over TCP) | no (HTTP and MQTT) | yes |
| Retained messages after a restart | no (in memory) | yes |

## Also open

- CLI `macbeth`; control plane and reconciler.
- Expiry of MQTT sessions whose client never returns (both).
- A cluster test across real machines, long runs, disk-full and an external consistency checker.
- Measurements against RabbitMQ and Kafka on the same machine (needs Docker), consume side and long runs, before any claim of being faster.
- Group commit on a single node for partitioned topics, queue journals, MQTT sessions and transactions.
- Mixed .NET/Rust clusters cannot replicate queues (their queue models differ).
- Deferred by decision: Terraform, Docker, Kubernetes on a real cluster, Arduino, Raspberry.
- NuGet and crates.io publishing: needs explicit authorization and a version.
