# macbeth-cli

**The `macbeth` command: work with a MACBETH server from a terminal.**

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
cargo install macbeth-cli
```

Requires Rust 1.88 or later.

Works against the Rust server and against the .NET server with `Macbeth:Line:Port`.

## Commands

```bash
macbeth ping
macbeth publish sensors/room1/temp 21.5
macbeth tail
macbeth queue create jobs --deliveries 5 --lease 30000
macbeth queue publish jobs jobs/email hello --priority 5
macbeth queue get jobs 10 --wait 5000 --ack
macbeth exchange declare events topic
macbeth exchange bind events jobs "alarm/#"
macbeth topic create orders 8
macbeth cluster members
macbeth --http http://127.0.0.1:8080 --api-key-file admin.key user list   # also: user set|remove, secret list|set|remove
```

Options: `--server host:port` (or `MACBETH_SERVER`), `--token-file` (or `MACBETH_TOKEN`), `--tls-ca`, `--tls-cert`, `--tls-key`, `--server-name`.

## Limits

- It needs a running server.

## Project status

Version 0.2.2 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/cli.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
