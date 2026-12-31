# macbeth-server

**The MACBETH server in Rust for Linux and Windows.**

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

With `--http-port` it also serves the administration pages at `/admin.html`: dashboard and configuration of queues, exchanges, streams, access rules and secrets.

## Install

```bash
cargo install macbeth-server
```

Requires Rust 1.88 or later.

## Run

```bash
macbeth-server --data ./data                      # line protocol on 127.0.0.1:1884, MQTT on 1883
macbeth-server --data ./data --setup              # wizard: database and first admin key
```

To listen on a network address use `--bind` together with authentication: `--token-file`, `--tls-cert`, `--tls-key`,
`--client-ca`, `--mqtt-users`. Without it the server refuses to start (`--allow-anonymous` overrides).

## What it offers

- Line protocol: log, work queues (priorities, delayed retries, dead letters), exchanges, partitioned topics, consumer groups, transactions.
- MQTT 5 (shared subscriptions, subscription identifiers, topic aliases, SCRAM-SHA-256) and 3.1.1. `--hash-password [--scram]` writes the line of a users file.
- Distributed locks over HTTP and `LOCK`/`UNLOCK`, replicated in a cluster without a database; compaction on a schedule (`--compaction-interval-seconds`).
- MQTT with QoS 0/1/2, retained messages, last will, persistent sessions, users, ACL and TLS.
- AMQP 0-9-1 (`--amqp-port`) for RabbitMQ clients.
- HTTP API (`--http-port`), with accounts and secrets in PostgreSQL or Redis; HTTPS with your certificate (`--http-tls-cert`) or a self-signed one the server makes (`--http-tls-auto`).
- Replicated cluster with automatic failover (`--cluster-id`), Prometheus metrics, retention.

## Limits

- In a cluster there is one leader for all queues.
- A cluster that mixes .NET and Rust nodes replicates queues, exchanges and streams only when the .NET nodes are `Portable` (from 0.2.0).

## Project status

Version 0.2.2 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/rust-server.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
