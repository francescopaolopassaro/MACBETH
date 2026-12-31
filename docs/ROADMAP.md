# MACBETH roadmap

Goal: production software that surpasses RabbitMQ (queues, routing) and Kafka (partitioned replicated log). This file lists what is missing, in order. Nothing here is done until it is tested on .NET and Rust.

## Where it stands

Exchanges, group commit, partitioned topics with consumer groups and idempotent producers; transactions; append-only log with CRC, retention and compaction; work queues with priority, delayed retry and dead letters; consumer groups over one log; MQTT broker with persistent sessions and QoS 2; Raft replication of messages, queues, exchanges, partitions, offsets and transactions, with failover and snapshots. All on .NET and Rust. Publish throughput has been measured for MACBETH only (docs/manual/performance.html).

## Gap to Kafka

1. Compaction in a cluster.
2. Partition groups give partitions their own leaders, but: consumer polls still go to the cluster leader, transactions cannot span groups (needs two-phase commit), clients do not route by themselves, and the gain has not been measured.
3. Cooperative (incremental) rebalancing: it is sticky but every member still has to take the new generation. MQTT bridge into partitions.
4. Batching and compression on the wire and on disk.

## Gap to RabbitMQ

1. AMQP 0-9-1 in a cluster has one leader for all queues (RabbitMQ spreads queue leaders), messages of at most 1 MiB, and no measurements. No virtual hosts or permissions, no `tx.*`, per-message expiration, single active consumer or policies. Tried with the .NET client only.
2. Push delivery with a prefetch limit on the line protocol and HTTP (today consumers ask, with long polling; AMQP and MQTT push).
3. Latency metrics on both.

## Parity between .NET and Rust

| Feature | .NET | Rust |
|---|---|---|
| HTTP API: queues, exchanges, partitioned topics, transactions, metrics | yes | yes |
| Users and login, secrets, tenant state, services, streams, ACL, retained listing, maintenance, platform pages, cluster page over HTTP | yes | yes |
| Queue routing rules fed by MQTT and `PUB` | yes | yes |
| Line protocol `RETAIN`, `COMPACT`, `XPUB` priority | yes | yes |
| Accounts, secrets and tenant state in Redis, shared between the two (tried with a stand-in, not a real Redis) | yes | yes |
| PostgreSQL as the other choice of database, setup wizard (`--setup`) with a shared file | yes | yes |
| ACL changes kept and replicated; lockout after wrong passwords | yes | yes |
| Cluster that mixes the two, for queues, exchanges, streams and AMQP (.NET nodes with `Portable`) | yes | yes |
| Retained messages replicated (also from a .NET node) | yes | yes |

## Also open

- Control plane and reconciler.
- A PostgreSQL in failover; platform pages against a real cluster and Docker.
- A cluster test across real machines, long runs, disk-full and an external consistency checker.
- Measurements against RabbitMQ and Kafka on the same machine (needs Docker), consume side and long runs, before any claim of being faster.
- Group commit on a single node for partitioned topics, queue journals, MQTT sessions and transactions.
- Mixed clusters: queues are kept in memory; offsets are numbered per queue; the conversion of existing .NET queues cannot be undone and has one test.
- Cluster tests need a longer election time when the whole suite runs at once.
- Mixed cluster: once, under load, a subscriber that joined a .NET follower just after a retained publish to a Rust leader did not get it. Probably the gap between the live delivery and the replicated retain; not reproduced.
- MQTT 5: the line protocol, HTTP and AMQP replies do not show the properties; a shared subscription is per cluster node; no server redirection; the SDK client speaks 3.1.1; no conformance suite has been run.
- Compaction in a cluster needs the catch-up of a follower to carry the gaps it leaves (today it asks for consecutive records, .NET and Rust).
- Scheduled compaction rewrites the whole main log and holds publishers meanwhile (cost not measured); none in a cluster.
- Deferred by decision: Terraform, Kubernetes on a real cluster, Arduino, Raspberry.
- NuGet, crates.io and Docker Hub: 0.2.2. A new version needs explicit authorization and a version number. No arm64 images.
