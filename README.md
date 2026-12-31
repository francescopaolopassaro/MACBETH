<p align="center">
  <img src="docs/banner-black.png" alt="MACBETH logo" width="100%">
</p>

# MACBETH

**MQTT And Cloud Broker for Event Transport Handling**

Website: https://macbeth.digitalsolutions.it/ · Source: https://github.com/francescopaolopassaro/MACBETH · License: MIT

> A hybrid messaging engine written natively in .NET, with an advanced MQTT facade, a Kafka-style stream engine, a RabbitMQ-style queue engine and Redis-style state services, all built on one append-only segmented log.

> **Languages:** MACBETH is implemented in **.NET** (the reference engine, server and SDKs) and **Rust** (`rust/`: core types, the append-only log and a small server for Linux and Windows) today. More languages will follow over time. Every implementation shares the same on-disk record frame and the same text and MQTT protocols, so a client or a log written in one language can be read by another.
>
> **License:** MACBETH is and will always be released under the MIT License. It is a free alternative for private and commercial use, with no usage limits, and the license will never change, as with other libraries that stay MIT.

MACBETH is **not** a wrapper or bridge around Kafka, RabbitMQ or Redis. The storage and delivery engines are implemented in this repository. Redis is used only as an optional state backend (presence, deduplication, rate limiting, device shadow), and Aspire is used only to orchestrate local and test environments.

This README is the **project's second memory**: it records the goals, the architecture, the decisions taken, the current status and the open work. Keep it up to date when a decision changes or a milestone is reached. Every new contributor should start here.

## The administration pages

Both servers serve them at `/admin.html`: sign in, change the first password, then watch and configure the broker.

![MACBETH administration: sign-in, overview, queues, exchanges, streams, partitioned topics, publish, retained messages, access rules, secrets and Kubernetes](docs/media/macbeth-ui.gif)

Recorded on a local test server with demo data. The charts show the last hour of one node and start again when it restarts. Manual: [docs/manual/admin.html](docs/manual/admin.html).

## Why "MACBETH"?

**MACBETH** (*MQTT And Cloud Broker for Event Transport Handling*) takes its name from **Giuseppe Verdi's** iconic opera, itself adapted from **William Shakespeare's** timeless tragedy.

Two great masters, one in literature and one in music, came together to shape a single, cohesive masterpiece. That is the exact philosophy behind this project: in modern distributed architectures, every microservice, edge device, and worker is like a skilled musician. Left alone, they only make noise; when guided by a single score and a steady conductor, they become one unified symphony.

**MACBETH** acts as that **conductor**, directing high-throughput event streams, reliable task queues, and edge MQTT traffic in perfect harmony, all from a single, unified flow.

### The Score: Opera Meets Engineering

Just like a Verdi opera is structured into acts, scenes, and cues, MACBETH maps theatrical concepts directly to its core architecture:

| Operatic Term | Technical Counterpart in MACBETH | Role in the Flow |
| :--- | :--- | :--- |
| **The Conductor** | **Router & Orchestra (admin panel)** | Directs every message along the right path using topic policies, wildcards (`+`/`#`), and backpressure. |
| **The Orchestra** | **Microservices & Edge Devices** | Independent producers, stream consumers, and competing workers playing in sync over MQTT. |
| **The Score** | **Append-Only Log (`.log` / `.idx`)** | The single source of truth on disk: immutable, ordered, CRC32C-protected, and replayable at any time. |
| **The Act (*Atto*)** | **Partition Segment** | Self-contained, sequential chapters of events managed with retention and log compaction. |
| **The Scene (*Scena*)** | **Queue Lease Engine** | Where action happens: competing consumers acquire exclusive leases, send `ACK`/`NACK`, and advance the watermark. |
| **The Encore** | **Stream Replay & `Seek`** | Kafka-style consumer groups can rewind offsets or seek by timestamp to replay past events without mutating the log. |
| **The Rehearsal** | **Retry & Backoff** | Failed messages get another chance with exponential backoff before leaving the stage. |
| **The Tragedy** | **Dead Letter Queue (DLQ)** | Messages that exhaust their attempts exit cleanly into quarantine, ready to be inspected or replayed. |
| **The Prompter** | **Redis State Layer** | Whispering presence, deduplication keys, rate limits, and device shadows right on cue. |

---

## Installation

> **Upgrade to 0.2.2 if you use compaction.** In 0.2.1 and older, compaction can remove a keyed message still waiting in a .NET queue, and treats the same key in two topics as one. The upgrade is one way: a message log that holds MQTT 5 messages with properties, written by 0.2.2, cannot be read by 0.2.1. In a cluster upgrade all nodes together.

### .NET (NuGet)

```bash
dotnet add package Macbeth.Delivery          # the broker as a library
dotnet add package Macbeth.Core
dotnet add package Macbeth.Storage.Log
dotnet add package Macbeth.Protocol.Mqtt     # MQTT server and client
dotnet add package Macbeth.Protocol.Amqp     # AMQP 0-9-1 for RabbitMQ clients
dotnet add package Macbeth.Protocol.Line     # line protocol shared with the Rust server
dotnet add package Macbeth.Orchestra
dotnet add package Macbeth.State.Redis
dotnet add package Macbeth.State.Postgres
dotnet add package Macbeth.Sdk               # client SDK for services
dotnet add package Macbeth.Services
dotnet add package Macbeth.Iot
dotnet add package Macbeth.Aspire.Hosting    # AppHost
dotnet add package Macbeth.Aspire.Client     # applications
```

### Rust (crates.io)

```bash
cargo install macbeth-server    # the server
cargo install macbeth-cli       # the `macbeth` command
cargo add macbeth-client        # in your project; --features tls for TLS
cargo add macbeth-core
cargo add macbeth-log
```

### Server images (Docker Hub)

| Image | Server |
|---|---|
| [`digitalsolutionsdotit/macbeth-server`](https://hub.docker.com/r/digitalsolutionsdotit/macbeth-server) | .NET: MQTT, HTTP API and admin panel; AMQP, line protocol and cluster by setting |
| [`digitalsolutionsdotit/macbeth-server-rust`](https://hub.docker.com/r/digitalsolutionsdotit/macbeth-server-rust) | Rust: line protocol; MQTT, AMQP, HTTP API and cluster by option; the `macbeth` command |

Tags `0.2.2` and `latest`, `linux/amd64` only. Both images **carry their own Redis**, already configured: it listens inside the container only and keeps accounts, secrets and tenant state under `/data/redis`. The [administration pages](#the-administration-pages) are on port 8080.

```bash
# .NET: pages and HTTP API on 8080, MQTT on 1883 with a user
docker run -d --name macbeth -p 8080:8080 -p 1883:1883 -v macbeth-data:/data \
  -e Macbeth__Mqtt__Username=app -e Macbeth__Mqtt__Password='<a long password>' \
  digitalsolutionsdotit/macbeth-server:0.2.2

# Rust: pages and HTTP API on 8080, the line protocol on 1884
docker run -d --name macbeth-rust -p 8080:8080 -p 1884:1884 -v macbeth-rust-data:/data \
  digitalsolutionsdotit/macbeth-server-rust:0.2.2

docker logs macbeth          # first password of `admin`, and the admin API key (shown once)
```

Then open `http://localhost:8080/admin.html`, sign in as `admin` with the password from the log, and choose a new one.

| Setting | Effect |
|---|---|
| `MACBETH_ADMIN_PASSWORD` | the first password of `admin` (12 characters or more) in place of a generated one; still changed at the first login |
| `MACBETH_TOKEN` | Rust: the token of the line protocol (otherwise generated and printed once) |
| `MACBETH_EMBEDDED_REDIS=false` | do not start the Redis of the container |
| `ConnectionStrings__redis` (.NET), `MACBETH_REDIS` (Rust) | use your own Redis (`host:port[,password=...]`); set it from the first start, because the choice is saved in `/data` |

Without an MQTT user the .NET server listens for MQTT inside the container only. Traffic in these examples is not encrypted: configure TLS before using an untrusted network, and publish port 8080 only where administrators are.

---

## Table of contents

- [Installation: NuGet, crates.io, Docker](#installation)

1. [Goals and non-goals](#1-goals-and-non-goals)
2. [Engineering principles](#2-engineering-principles)
3. [Architecture](#3-architecture)
4. [Repository layout](#4-repository-layout)
5. [Current status](#5-current-status)
6. [Roadmap](#6-roadmap)
7. [.NET Aspire integration](#7-net-aspire-integration)
8. [Dashboard UI library (vanilla JS / CSS)](#8-dashboard-ui-library-vanilla-js--css)
9. [Rust libraries (planned)](#9-rust-libraries-planned)
10. [Getting started](#10-getting-started)
11. [Testing](#11-testing)
12. [Docker](#12-docker)
13. [Coding conventions](#13-coding-conventions)
14. [Decision log](#14-decision-log)
15. [Glossary](#15-glossary)
16. [Call for collaborators](#16-call-for-collaborators)
17. [License](#17-license)

---

## 1. Goals and non-goals

### Goals

- Provide **one storage engine** (append-only, segmented, CRC-protected) that serves **two delivery semantics**:
  - **Stream engine (Kafka-like):** partitioned streams, offsets, consumer groups, temporal replay, retention, log compaction.
  - **Queue lease engine (RabbitMQ-like):** exclusive checkout through lease tokens, ACK / NACK with delay, automatic reclaim of expired leases, dead-letter queue (DLQ) and dead-letter exchange (DLX), per-partition committed watermark.
- Provide **Redis-style services** on top of the broker: presence, idempotency / deduplication, rate limiting, device shadow (digital twin), optional locks and coordination.
- Expose an **MQTT facade** (QoS 0/1/2, last-will, retained messages) so that IoT devices and MQTT clients can use the system without knowing the internals.
- Ship **reusable modular packages** so that .NET applications can reference only the components they need.
- Ship a **Server host** and **Docker images** to test end-to-end: MACBETH server + sample client app + Redis.
- Integrate with **.NET Aspire** for local orchestration and for application-side configuration and health checks.
- Provide **Rust libraries under the MIT license** (planned, see section 9).

### Non-goals (for now)

- Being a drop-in replacement for Kafka, RabbitMQ or any existing broker at scale.
- Cross-datacenter replication (out of scope for the first milestones).
- Interpreting message payloads. The payload is opaque bytes.

---

## 2. Engineering principles

These principles are binding for every change. Reviewers should reject changes that break them.

| Principle | Meaning in practice |
|---|---|
| **Single source of truth on disk** | Every partition is a segmented append-only log (`.log`) with a sparse index (`.idx`) and an optional time index (`.tidx`). |
| **Two semantics, one log** | Stream and queue engines read the same log. The stream engine never mutates the log; the queue engine keeps its lease state in a durable, recoverable form. |
| **Zero superfluous allocations on the hot path** | Prefer `Span<byte>`, `ReadOnlySpan<byte>`, `ArrayPool<byte>`, `System.IO.Pipelines`. Bounded `Channel<T>` for backpressure. |
| **At-least-once and idempotency** | Assume duplicates and sudden crashes (`kill -9`). Never lose an ACK or a lease without a persistent, recoverable trace. |
| **Multi-tenancy and security** | Isolation by `TenantId` prefix, topic ACLs, TLS / mTLS or configurable MQTT auth, payload size limits, rate limits per tenant and per device. |
| **Modular packages** | A client application must be able to reference `Macbeth.Core` alone, or `Macbeth.Delivery` alone, without pulling the whole server. |

### Target stack

- **.NET 10** (one version across the whole solution).
- `System.IO.Pipelines`, `System.Threading.Channels`.
- `StackExchange.Redis` for the Redis-backed state services.
- `System.Text.Json` by default; MessagePack or Protobuf are candidates for the wire format.
- CRC-32C for record frames (see decision D-004 for why it is implemented locally).

---

## 3. Architecture

```
            MQTT clients / devices            .NET applications / Rust clients
                     │                                   │
          ┌──────────▼──────────┐              ┌─────────▼──────────┐
          │ Protocol.Mqtt        │              │ SDKs (client libs)  │
          │ QoS 0/1/2, LWT,      │              │ Core, Delivery,     │
          │ retained             │              │ Aspire.Client       │
          └──────────┬──────────┘              └─────────┬──────────┘
                     │                                   │
          ┌──────────▼───────────────────────────────────▼──────────┐
          │                 Delivery (routing and engines)           │
          │   Routing / exchanges · StreamEngine · QueueLeaseEngine   │
          └──────────┬───────────────────────────────┬──────────────┘
                     │                               │
          ┌──────────▼──────────┐        ┌──────────▼──────────┐
          │ Storage.Log          │        │ State.Redis          │
          │ segments, .idx,      │        │ presence, dedup,     │
          │ .tidx, recovery,     │        │ rate limit, shadow,  │
          │ compaction           │        │ offset snapshots     │
          └─────────────────────┘        └─────────────────────┘

          Orchestra (health, metrics, topics, ACL, DLQ inspect/replay, stream seek)
          Server (host that runs MQTT listener + ControlPlane + reconciler / retry / compactor)
```

### Storage record format

Every record is framed as:

```
int32  bodyLength          (little-endian)
uint32 crc32c(body)        (little-endian)
body:
  int64  offset
  int64  timestampMs       (Unix epoch, UTC)
  int32  keyLength         (-1 means no key)
  bytes  key               (UTF-8)
  uint16 topicLength
  bytes  topic             (UTF-8, concrete topic name)
  bytes  payload           (rest of the body, opaque)
```

Recovery on open:

1. Scan every segment in offset order.
2. Validate length bounds, CRC-32C and offset continuity.
3. Truncate a torn tail (partial or corrupt frame) and **drop every later segment**, because data after a gap is unreachable without losing offset contiguity.
4. Rebuild the sparse index in memory.

### Delivery semantics

- **Stream:** a consumer group holds an offset cursor. Reading never mutates the log. `Seek` can go to an offset or to a timestamp.
- **Queue:** a message is checked out with a `LeaseToken` for a time window. `Ack` removes it from the in-flight set. `Nack(delay?)` returns it to the queue after an optional delay. Expired leases are reclaimed automatically. After a configurable number of failed deliveries the message moves to the DLQ.
- **Committed watermark:** a partition never advances past the first un-ACKed message.

---

## 4. Repository layout

```text
MACBETH/
├── MACBETH.sln
├── README.md                     ← this file (project memory)
├── LICENSE                       ← MIT
├── docker/                       ← Dockerfile.server, Dockerfile.client, entrypoint, docker-compose.yml, image smoke test
├── src/
│   ├── Macbeth.Core/               Canonical models, MessageEnvelope, TopicMatcher, policies, errors
│   ├── Macbeth.Storage.Log/        PartitionLog, segments, recovery, CRC-32C, sparse index
│   ├── Macbeth.Delivery/           StreamEngine, QueueLeaseEngine, routing
│   ├── Macbeth.State.Redis/        Presence, dedup, rate limit, shadow (Redis and in-memory)
│   ├── Macbeth.State.Postgres/     The same state in PostgreSQL
│   ├── Macbeth.Protocol.Mqtt/      MQTT 3.1.1 and 5 listener, 3.1.1 client, TLS
│   ├── Macbeth.Orchestra/          Admin API: health, metrics, streams, queues, ACL, secrets, platform, logs, login, services
│   │   └── wwwroot/dashboard/      Vanilla JS / CSS dashboard UI library for MACBETH
│   ├── Macbeth.Server/             Host: MQTT, Orchestra API, state services, background maintenance
│   ├── Macbeth.Samples.Client/     Sample .NET app: publisher, stream consumer, queue workers, DLQ test
│   ├── Macbeth.Aspire.Hosting/     AppHost extensions: AddMacbethServer(...)
│   └── Macbeth.Aspire.Client/      Application extensions: AddMacbethClient(...), health check
└── tests/
    ├── Macbeth.Storage.Tests/      Log, recovery, CRC, segment roll, persistent index (16 tests passing)
    ├── Macbeth.Delivery.Tests/     Broker, queues, streams, topic matcher (90 tests passing)
    └── Macbeth.Integration.Tests/  End-to-end tests: MQTT, HTTP API, login, secrets, platform, SDK, logs, tenant ACL, Rust server interop (220 tests passing, including RabbitMQ client, CLI, HTTP on both servers, line protocol on both servers, .NET MQTT client against the Rust MQTT server: plain, auth, ACL, TLS, retained, last will, QoS 2, persistent session)
```

Rule: **dependencies point downward.** `Core` depends on nothing. `Storage.Log` and `State.Redis` depend on `Core`. `Delivery` depends on `Core` and `Storage.Log`. Protocol and ControlPlane depend on `Delivery`. Only `Server` and the samples compose everything.

---

## 5. Current status

Last updated: **2026-12-30**.

New since the previous update: MQTT 3.1.1 server with TLS and mutual TLS; PBKDF2 hashed MQTT users; topic ACL; Orchestra API keys with Reader and Admin roles; EF Core code-first schema with the `InitialCreate` migration; encrypted secret store (PostgreSQL, Redis or memory); IoT gateway; request/reply between services; Kubernetes manifests; Terraform for Redis on AWS, Azure and GCP; Rust `macbeth-core` crate, with the frame interop vector verified against .NET.

Setup wizard (done): `Macbeth.Server --setup` lets you choose memory, PostgreSQL or Redis, tests the connection, applies the EF Core migrations, creates the first admin API key (shown once, stored as a hash) and writes `macbeth.setup.json`. The connection string is encrypted with AES-GCM under a master key taken from `MACBETH_MASTER_KEY` or `master.key` in the data directory. Secret endpoints (done): `GET /api/v1/secrets` lists names, `PUT /api/v1/secrets/{name}` stores a value and `DELETE` removes it. Admin key only; values are never returned, and names are validated.

Aspire AppHost (done): `dotnet run --project src/Macbeth.Aspire.AppHost` starts MACBETH and the sample client. Tests start the AppHost in library, existing-server, Docker (with `MACBETH_TEST_DOCKER=1`) and Rust mode.

Cluster and image management in Orchestra (done): `GET /api/v1/platform/nodes?cli=kubectl|oc`, `GET /api/v1/platform/pods?namespace=...`, `POST /api/v1/platform/manifests` (apply YAML or JSON from the body), `DELETE /api/v1/platform/pods/{namespace}/{name}`, and `POST /api/v1/platform/images/push` (registry credentials read from the secret store as `user:password`, sent to `docker login --password-stdin`). The CLI is chosen from an allow-list (`kubectl` or `oc`), commands run without a shell, and names are validated. Tested with a fake command runner.

Developer SDK (done): `Macbeth.Sdk` connects a service in a few lines: `await using var mb = await MacbethConnection.ConnectAsync("mqtt://localhost:1883", "orders");`, then `PublishAsync`, `SubscribeAsync` with MQTT wildcards, and automatic presence. Each instance publishes a retained status on `services/{service}/{instance}/status` with a heartbeat every 10 seconds; if it crashes, the last-will marks it offline. `GET /api/v1/services` lists services and their live instances.

Orchestra login (done, both servers): the default account is `admin` / `admin`. The first login reports `mustChangePassword`, and the API answers 423 to every other call until the password is changed. The new password needs at least 12 characters and cannot be the default or the user name. The default password is accepted only from the server's own machine. Sessions last 8 hours; with a database they survive a restart and are shared by the servers on it. Users are stored as encrypted secrets: the changed password survives a restart when a database is configured ([PostgreSQL or Redis](docs/manual/databases.html), chosen with the setup wizard of either server), and is lost in memory mode. After 5 wrong passwords for a user from one address (100 from one address) both servers answer 429 for 15 minutes; with a database the count holds across restarts and is shared by the servers on it.

Administration pages (both servers): `/admin.html` with sign-in, KPI and charts built on the dashboard library (section 8), and pages for queues, exchanges, streams, partitioned topics, publishing, retained messages, access rules, secrets, users (add, temporary password, role, removal); `/cluster.html` shares the login. `GET /api/v1/metrics/history` gives the last hour, one sample every five seconds. See [docs/manual/admin.html](docs/manual/admin.html).

Multi-pod logs (done): `GET /api/v1/platform/logs` streams the logs of every pod and container matching a label selector, as server-sent events, and the cluster page has a log panel. Attribution: the behaviour was studied from the MIT-licensed Lens extension `andrea-falco/lens-multi-pod-logs`; the implementation is MACBETH's own.

Rust parity (rule: updated at every step). Tests from the last run: .NET 330 of 330 (storage 16, delivery 90, integration 220, Aspire 4; the Docker one returns without running; those of PostgreSQL ran against PostgreSQL 17 and those of shared Redis locks against Redis 7, and they return without running when `MACBETH_TEST_POSTGRES` and `MACBETH_TEST_REDIS` are not set), Rust 149 of 149 (core 52, log 16, server 73 unit + 8 interop; the `macbeth` command is tested from .NET). Under full load some cluster and TLS tests fail now and then (an election during the test, a time-out) and pass when repeated. With partition groups the partitions have their own leaders, spread over the nodes ([cluster](docs/manual/cluster.html); the speed-up has not been measured). Cluster members can be added and removed while it runs; queues have a TTL, a length limit and a dead-letter topic; retained messages survive a restart; abandoned MQTT sessions can expire. Message logs roll by size and age and keep a maximum of days and/or size, also in a cluster ([settings](docs/manual/storage-log.html)). On both: [a replicated cluster with automatic failover](docs/manual/cluster.html) for messages, queues, exchanges, partitioned topics, consumer offsets and transactions (Raft with snapshots: the replicated log is shortened, and a lagging or empty node gets the state from the leader; a .NET and a Rust node can be mixed: with `Macbeth:Cluster:Portable=true` on the .NET nodes also for queues, exchanges, streams and AMQP), [transactions](docs/manual/transactions.html), MQTT persistent sessions and QoS 2, partitioned topics with sticky consumer groups, idempotent producers and added partitions ([manual](docs/manual/partitions.html)), direct, topic, fanout and headers [exchanges](docs/manual/exchanges.html), long polling, [Prometheus metrics](docs/manual/monitoring.html), group commit ([measurements](docs/manual/performance.html), 32 publishers on one development machine: single node about 9,200 (.NET) and 7,700 (Rust) durable messages per second, three-node cluster about 7,100 and 7,900; Kafka and RabbitMQ have not been measured). `macbeth-server` offers:

- **Line protocol** (port 1884): append and read by offset or time, bulk publish with progress, work queues (priority, delayed retries, dead letters and dead-letter topic, durable through a journal), consumer groups, retention, compaction, deduplication keys, presence, per-connection rate limit. Token authentication (`--token-file` or `MACBETH_TOKEN`) and TLS / mutual TLS (`--tls-cert`, `--tls-key`, `--client-ca`).
- The .NET server serves the same line protocol (`Macbeth:Line:Port`); a test sends the same lines to both and compares the replies. See docs/manual/line-protocol.html.
- Users on the line protocol (`LOGIN`), held to the ACL: they publish, consume and lock only what a rule grants; the token stays administrator ([users and permissions](docs/manual/line-protocol.html#users)). Both servers.
- **`macbeth` command** (`rust/crates/macbeth-cli`): queues, exchanges, topics, groups and cluster from a terminal, against either server. See docs/manual/cli.html.
- **HTTP API** on both servers, same paths and JSON (`--http-port` on Rust): messaging, streams, retained messages, ACL, services, tenant state, login, secrets, platform pages and the cluster page. ACL changes are kept over a restart and replicated. HTTPS with your own certificate, or with a self-signed one the server makes (`Macbeth:Https:Auto`, `--http-tls-auto`). See docs/manual/http.html.
- **[Distributed locks](docs/manual/locks.html)** with fencing tokens over HTTP and the line protocol (waiting in turn, SDK helpers, replicated in a cluster without a database), and **compaction on a [schedule](docs/manual/storage-log.html)**, on both servers.
- **Database of your choice** on both servers, PostgreSQL or Redis, for accounts, secrets and tenant state, shared between the two. See docs/manual/databases.html.
- **AMQP 0-9-1** on both servers (`--amqp-port`, `Macbeth:Amqp:Port`), tested with the official RabbitMQ client for .NET. Also on a cluster: any node can be connected to and queues are replicated (messages up to 1 MiB, one leader for all queues). See docs/manual/amqp.html.
- **MQTT 5 and 3.1.1** (port 1883; [MQTT 5](docs/manual/mqtt5.html): reason codes, properties, expiry, subscription options, shared subscriptions, subscription identifiers, SCRAM-SHA-256): QoS 0/1/2, wildcards, retained, last will, persistent sessions on disk, users with PBKDF2 hashes, topic ACLs, TLS / mutual TLS.
- **Production guards**: log flushed to disk before acknowledging (`--no-fsync` turns it off), limits on connections, line and packet size and subscriptions, slow consumers disconnected, refusal to listen on the network without authentication (`--allow-anonymous` overrides).

What is missing to replace RabbitMQ or Kafka is listed in [docs/ROADMAP.md](docs/ROADMAP.md): above all queue leaders spread over the nodes, compaction in a cluster and measurements against both.

Validation status (this machine):
- Docker images: `linux/amd64`, run on Docker 28.5 with `python docker/test-images.py`: first login and password change, data kept over a restart and over `kill -9`, tenant state in a real Redis (own and external), on both servers. MQTT, API key and line protocol were also tried.
- `docker compose` with the sample profile: the sample client publishes, consumes and ends with code 0.

Version 0.2.2 of the 14 libraries is on [NuGet](https://www.nuget.org/packages?q=Macbeth), of the 5 crates on [crates.io](https://crates.io/crates/macbeth-server), and the two server images are on Docker Hub ([Installation](#installation)).

| Area | Status | Notes |
|---|---|---|
| Solution and project structure | Done | All projects from the spec exist and build. |
| `Macbeth.Core`: `MessageEnvelope`, `TopicMatcher` | Done | MQTT `+` / `#` rules, `$` topics excluded from root wildcards. Tested. |
| `Macbeth.Storage.Log`: segmented log, recovery, CRC-32C | Done | Append, read by offset, segment roll, torn-tail truncation, timestamp lookup. Tested. |
| `Macbeth.Storage.Log`: persistent `.idx` / time index | Done | Offset and time index saved per segment, trusted only when the segment file matches; rebuilt otherwise. Time lookup uses binary search. Tested. |
| `Macbeth.Storage.Log`: compaction and retention | Done (.NET, Rust) | Retention by size and by age, on demand and on each roll; compaction by key with tombstones, batched; gap-tolerant recovery. Tested (15 .NET storage tests, 15 Rust log tests). Rust: retention and compaction in macbeth-log, wired to the server (`RETAIN`, `COMPACT` on the live log).|
| `Macbeth.Delivery`: StreamEngine, QueueLeaseEngine | Done | Queues: leases, ack, nack, reclaim, DLQ, replay, TTL, dead-letter exchange. Streams: consumer groups, commit, seek. Consumer groups persist their offsets across restarts (tested), and expose lag and listing. |
| `Macbeth.State.Redis` | Done (in-memory and Redis) | Presence, dedup, rate limit, device shadow, distributed locks. Run against a real Redis by the image and lock tests. |
| `Macbeth.Protocol.Mqtt` | Done | MQTT 3.1.1 and 5 server, 3.1.1 client: QoS 0/1/2, retained messages, last will, username and password, ACL, optional TLS. Tested end to end. |
| `Macbeth.Orchestra` | Done | Admin API, login and users, secrets, platform (nodes, pods, images, logs), services, cluster UI. Tested. |
| `Macbeth.Server` | Done | Host for MQTT, Orchestra API, state services and maintenance; setup wizard. |
| `Macbeth.Samples.Client` | Done | Publishes over MQTT, works a queue with ack, nack and dead letters, reads a stream with committed offsets. |
| `Macbeth.Aspire.Hosting` | Done | Library, existing-server, Docker and Rust modes, with health checks; each started by a test. |
| `Macbeth.Aspire.Client` | Done | `AddMacbethClient` binds options from a connection string and adds a TCP health check; the application connects with `Macbeth.Sdk` or `MqttClient`. |
| Docker images and compose | Done (amd64) | Server images with Redis on board (`docker/entrypoint.sh`), published on Docker Hub. The sample client image is built by compose (`--profile sample`) and is not published. |
| Rust libraries (MIT) | Done | `macbeth-core`, `macbeth-log`, `macbeth-client`, `macbeth-server`, `macbeth-cli`, on crates.io. See section 9. |
| Integration tests | Done | 171 tests, end to end, including the Rust server interop. |

---

## 6. Roadmap

### Milestone 1: Storage and topic model
- [x] Envelope, topic matcher, segmented log, recovery, CRC-32C.
- [x] Persistent `.idx` and time index with rebuild on open.
- [x] Retention policy (by size and by age) and log compaction by key with tombstones (.NET and Rust).

### Milestone 2: Delivery engines
- [x] StreamEngine: consumer groups, cursor commit, `Seek` by offset and by time, replay.
- [x] QueueLeaseEngine: `LeaseToken`, ACK, NACK with delay, lease expiry reclaim, DLQ, committed watermark, replay.
- [x] Bulk publish progress: `PublishManyAsync` reports percent, done, failed, elapsed and remaining time through `IProgress<BulkProgress>`.
- [x] SDK retry (`RetryPolicy`, exponential backoff with jitter) and per-client pacing (`RateLimiter`, token bucket). Between services the answer is a queue, not a rate limit.
- [x] State services in Rust (in memory): deduplication keys (`DEDUP <key> <ttl ms>`), presence with expiry (`PRESENCE SET|GET|LIST|CLEAR`), and a per-connection rate limit (`RATE <per second> <burst>`, the connection waits instead of being refused).
- [x] Bulk publish with progress in Rust and .NET (`BULK <topic> <count>`, base64 lines on one connection, `PROGRESS` every 1000, invalid lines counted and skipped; `MacbethRustClient.BulkPublishAsync` tested against the real server).
- [x] Rust server interop: `MacbethRustClient` (.NET) talks to `macbeth-server` over its line protocol (PING, PUB, READ). Tested against the real binary. Manual: docs/manual/rust-server.html.
- [x] Dead-letter exchange in .NET (`QueueOptions.DeadLetterTopic`): a dead-lettered message is also published to a topic, and a queue with a matching rule receives it. Rust has it too (`QCREATE` with a dead-letter topic).
- [x] Queue message TTL in Rust and .NET (`WorkQueue::set_ttl`, `QueueOptions.MessageTtl`): expired messages go to dead letters, never delivered.
- [x] SDK overflow: `SpillingPublisher` retries, then moves messages to a bounded overflow queue instead of dropping them. Drain worker `OverflowDrainer`: acks after delivery, nacks with delay on failure.
- [x] SDK queue client `MacbethQueueClient` (enqueue, dequeue, ack, nack, stats, DLQ replay), tested end-to-end.
- [x] Routing: exchanges (direct, topic, fanout, headers, words) and routing keys with wildcards, on both servers.
- [x] Durable state for leases and offsets: it survives `kill -9` (`docker/test-images.py`, both servers).

### Milestone 3: State services (Redis)
- [x] Presence, idempotency / dedup, rate limit per tenant and per device, device shadow.
- [x] Distributed locks with fencing tokens, in memory, Redis or PostgreSQL, on both servers ([manual](docs/manual/locks.html)).

### Milestone 4: MQTT facade
- [x] MQTT 3.1.1 listener, QoS 0 / 1 / 2, retained messages, last-will.
- [x] MQTT 5 on both servers ([what is and is not supported](docs/manual/mqtt5.html)).
- [x] Authentication (username / password, token) and TLS / mTLS.

### Milestone 5: Server, ControlPlane and operations
- [x] Control Plane API: health, metrics, topic and ACL management, DLQ inspect and replay, stream seek.
- [x] Background services: expired leases are given back (retry) and retention is applied.
- [x] Compaction of the main log on a schedule, on both servers, not in a cluster ([settings](docs/manual/storage-log.html)).
- [x] Dockerfiles and docker-compose (server with its Redis, sample client).

### Milestone 6: Client packages and Rust
- [x] Publish the modular .NET packages to NuGet (0.2.2), the crates and the server images.
- [x] Rust crates under the MIT license (section 9).

### Milestone 7: Aspire end to end
- [x] `Macbeth.Aspire.AppHost` sample that starts MACBETH and the sample client (in Docker mode the image brings its Redis).
- [x] Integration tests that run against the AppHost.

---

## 7. .NET Aspire integration

MACBETH provides two libraries for [.NET Aspire](https://learn.microsoft.com/dotnet/aspire/):

| Package project | Used by | Purpose |
|---|---|---|
| `Macbeth.Aspire.Hosting` | The AppHost project | Adds a MACBETH server resource to the distributed application. |
| `Macbeth.Aspire.Client` | Any application that talks to MACBETH | Binds client options from the connection string injected by Aspire and adds a health check. |

### 7.0 Library, existing server, Docker or Rust

```csharp
var macbeth = builder.AddMacbethFromConfiguration("macbeth");   // Macbeth:Mode = Library (default) | Server | Docker | Rust
builder.AddProject<Projects.MyService>("my-service").WithMacbeth(macbeth);
```

Library, existing-server and Rust modes are tested by `tests/Macbeth.Aspire.Tests`; the Docker one runs with `MACBETH_TEST_DOCKER=1`. See [docs/manual/aspire.html](docs/manual/aspire.html).

### 7.1 AppHost side

```csharp
// Program.cs of the AppHost
using Macbeth.Aspire.Hosting;

var builder = DistributedApplication.CreateBuilder(args);

var redis = builder.AddRedis("redis");

var macbeth = builder.AddMacbethServer("macbeth", mqttPort: 1883, httpPort: 8080)
                     .WithReference(redis);   // optional: state services use Redis

builder.AddProject<Projects.Macbeth_Samples_Client>("sample-client")
       .WithReference(macbeth);

builder.Build().Run();
```

What `AddMacbethServer` does:

- Creates a `MacbethServerResource`, which is a container resource.
- Builds `docker/Dockerfile.server` when run from the repository, otherwise pulls `digitalsolutionsdotit/macbeth-server:0.2.2`.
- Exposes endpoint `mqtt` (scheme `mqtt`, container port 1883) and endpoint `http` (container port 8080).
- Parameters `mqttPort` and `httpPort` set host ports; when omitted, Aspire chooses them.

Exposed properties for other resources:

- `MacbethServerResource.MqttEndpoint`: an `EndpointReference` for the MQTT endpoint.
- `MacbethServerResource.HttpEndpoint`: an `EndpointReference` for the HTTP endpoint.

### 7.2 Application side

```csharp
// Program.cs of an application that uses MACBETH
using Macbeth.Aspire.Client;

var builder = Host.CreateApplicationBuilder(args);

builder.AddMacbethClient("macbeth", o =>
{
    o.TenantId = "factory-01";
    o.HealthCheckTimeout = TimeSpan.FromSeconds(2);
});

var app = builder.Build();
app.Run();
```

What `AddMacbethClient` does:

- Reads the connection string named `macbeth` (Aspire injects it with `WithReference`). Its value is a URI such as `mqtt://localhost:1883`.
- Registers `MacbethClientOptions` with validation on startup (`ValidateOnStart`): the endpoint must be an absolute URI.
- Applies the optional `configure` callback after the connection string.
- Registers a health check named `macbeth` with tag `macbeth`. It opens a TCP connection to the endpoint within `HealthCheckTimeout` and reports Healthy or Unhealthy.

The client publishes and subscribes through `Macbeth.Sdk` and the MQTT adapter; the Aspire client only checks that the endpoint is reachable.

### 7.3 Aspire status

The library, existing-server, Docker and Rust modes are done, with health checks of the resources.

---

## 8. Dashboard UI library (vanilla JS / CSS)

The dashboard UI is **vanilla JavaScript and CSS, with no framework and no external dependencies**. The files are in `src/Macbeth.Orchestra/wwwroot/dashboard/`:

| File | Purpose |
|---|---|
| `macbeth-dashboard-widgets.js` / `.css` | KPI widgets: KPI tiles, gauges, donuts, bars, with an event and action registry. |
| `macbeth-dashboard-modern-charts.js` / `.css` | Chart rendering and styles, extending the widgets library. |
| `macbeth-dashboard-container.js` / `.css` | Dashboard container: layout grid, edit mode (move, resize, hide), layout persistence. |
| `macbeth-dashboard-data-views.js` / `.css` | Data views for tables and lists fed by the widgets. |

Each file starts with a comment identifying it as a MACBETH library.

Known points:

- The JavaScript global namespace is `MacbethDashboard` (for example `root.MacbethDashboard.mount(...)`), and the container is `MacbethDashboardContainer`. The rename is done in all files; no third-party names remain in the code.
- `admin.html` uses the widgets and modern charts; the container and the data views are not used by any page yet. The labels the pages do not set (errors, data views) are in Italian.
- The JSON schema used by the original widgets (`kpi-response.schema.json`) was intentionally **not** copied. Decide whether MACBETH will adopt it before copying it.

---

## 9. Rust libraries and server

The Rust libraries are **licensed under MIT**, so that Rust applications can reuse the storage record format and, later, speak the MACBETH protocol.

Crates (Cargo workspace under `rust/`), all on crates.io with the MIT license and a `README.md`. An interoperability vector checks that Rust and .NET produce the same frame bytes for the same input.

| Crate | Purpose | Tests |
|---|---|---|
| `macbeth-core` | Envelope, topic matcher, CRC-32C, record frame, queues, Raft, tenant scoping | 51 |
| `macbeth-log` | Append-only segmented log, recovery, retention, compaction, consumer groups, partitions | 15 |
| `macbeth-server` | Line protocol, MQTT, AMQP, HTTP API, administration pages, cluster | 73 unit + 8 interop |
| `macbeth-client` | Client of the line protocol, with TLS as a feature | with the server's interop tests |
| `macbeth-cli` | The `macbeth` command | from the .NET tests |

---

## Manual

The HTML manual is in [`docs/manual/`](docs/manual/index.html). Every feature has its own page; new features must add one before they are considered done.

## 10. Getting started

### Prerequisites

- .NET SDK 10 (the solution targets `net10.0`).
- Docker Desktop (for the container images, from milestone 5 on).
- Optional: Redis (or the Aspire-managed Redis container).

### Build and test

```bash
git clone <repository-url> MACBETH
cd MACBETH
dotnet build MACBETH.sln
dotnet test MACBETH.sln
```

### Run the storage library in a scratch program

```csharp
using Macbeth.Core;
using Macbeth.Storage.Log;
using System.Text;

using var log = new PartitionLog("./data/partition-0");

var offset = log.Append(new MessageEnvelope(
    Topic: "sensors/room1/temp",
    Payload: Encoding.UTF8.GetBytes("21.5"),
    TimestampMs: DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
    Key: "room1"));

foreach (var record in log.Read(fromOffset: 0, maxCount: 100))
{
    Console.WriteLine($"{record.Offset} {record.Envelope.Topic} {Encoding.UTF8.GetString(record.Envelope.Payload.Span)}");
}
```

---

## 11. Testing

| Project | What it covers | Status |
|---|---|---|
| `Macbeth.Storage.Tests` | CRC-32C check value, append and read order, reopen, torn-tail recovery, segment roll, timestamp lookup, rejection of wildcard topics, persistent index, retention, compaction, truncation | 15 passing |
| `Macbeth.Delivery.Tests` | MQTT wildcard matching, filter validation, topic name validation, queues, streams, partitions, exchanges, transactions, Raft, snapshots, retention, retained messages, queue limits | 85 passing |
| `Macbeth.Integration.Tests` | End-to-end through the server and AppHost, AMQP with the RabbitMQ client, line protocol, HTTP on both servers, the `macbeth` command | 171 passing |
| `Macbeth.Aspire.Tests` | Aspire hosting modes (the Docker one returns without running) | 4 passing |

Run all tests with `dotnet test MACBETH.sln`.

Testing rules:

- Every change to the storage format needs a test that reads a frame written by the previous version (compatibility).
- Crash scenarios must be simulated by writing partial frames to disk, as in `Torn_tail_is_truncated_on_recovery`.
- Temporary data goes under the system temp folder and is deleted in `Dispose`.

---

## 12. Docker

The server images are on Docker Hub (see [Installation](#installation)). Files in `docker/`:

- `Dockerfile.server`: the .NET server (`digitalsolutionsdotit/macbeth-server`).
- `Dockerfile.rust`: the Rust server and the `macbeth` command (`digitalsolutionsdotit/macbeth-server-rust`).
- `Dockerfile.client`: image for `Macbeth.Samples.Client` (not published).
- `entrypoint.sh`: starts the Redis of the image, runs the setup on the first start, makes the first password.
- `test-images.py`: smoke test of the two images on a local Docker.
- `docker-compose.yml`: MACBETH server (with its Redis) and the sample client, with the MQTT and HTTP ports exposed.

For local end-to-end testing without compose, the Aspire AppHost (section 7) is the preferred path.

---

## 13. Coding conventions

- **Language:** C# with nullable reference types and implicit usings enabled. File-scoped namespaces. Primary constructors where they reduce boilerplate.
- **Naming:** namespaces match project names (`Macbeth.Storage.Log`). Public types are `sealed` unless designed for inheritance.
- **Errors:** invalid arguments throw `ArgumentException` family exceptions. Corrupt data on disk is never thrown to callers during reads: it is handled by recovery.
- **Allocations:** on the hot path, prefer `Span<T>`, `ArrayPool<T>` and `Memory<T>`. Document any remaining allocation with a comment.
- **Comments:** XML doc on public API. Inline comments explain *why*, not *what*.
- **Language of the repository:** code identifiers and this README are in English. Developer conversation may be in Italian.
- **Git:** one logical change per commit. Commit messages in English, imperative mood.

---

## 14. Decision log

Each decision has an ID. When a decision changes, add a new entry that supersedes the old one instead of editing history.

| ID | Date | Decision | Reason |
|---|---|---|---|
| D-001 | 2026-12-28 | Build the storage and delivery engines natively in .NET. No Kafka, RabbitMQ or Redis wrapper. | Core requirement of the project. |
| D-002 | 2026-12-28 | Solution file is `MACBETH.sln` (classic format). | The .NET 11 SDK creates `.slnx` by default; the specification names `.sln`. Use `dotnet new sln --format sln`. |
| D-003 | 2026-12-28 | Target framework `net10.0` for every project. | Specification requires .NET 10 across the solution. |
| D-004 | 2026-12-28 | CRC-32C is implemented locally in `Macbeth.Storage.Log` (`Crc32C.cs`), not taken from a package. | The `System.IO.Hashing` package does not provide CRC-32C; it provides `Crc32` (IEEE), `Crc64` and xxHash. The check value `0xE3069283` for `"123456789"` is verified by a test. |
| D-005 | 2026-12-28 | Recovery drops every segment after the first corrupt frame. | Keeping data after a gap would break offset contiguity. Losing the uncommitted tail is acceptable under at-least-once delivery. |
| D-006 | 2026-12-28 | Sparse index is rebuilt in memory on open; `.idx` / `.tidx` files are not persisted yet. | Keeps the first version small. Persistence is milestone 1. |
| D-007 | 2026-12-28 | Aspire hosting is a library (`Macbeth.Aspire.Hosting`), the AppHost sample is separate. | Applications can reference only the client package, and only AppHosts need the hosting package. |
| D-008 | 2026-12-28 | Aspire server resource runs as a container from the `macbeth/server` image. | Makes the same artifact run locally in Aspire and in Docker compose. |
| D-009 | 2026-12-28 | The dashboard UI is vanilla JavaScript and CSS. | Requirement: no framework. |
| D-010 | 2026-12-28 | Dashboard JavaScript global namespace kept for now. | Superseded by D-012. |
| D-012 | 2026-12-28 | The dashboard global namespace is renamed to `MacbethDashboard` (and `MacbethDashboardContainer`). | Requirement: no third-party names in the code. The CSS class prefix `dbm-` is kept for now. |
| D-011 | 2026-12-28 | Rust libraries will be MIT and live in `rust/`. | Requirement: MIT licence for Rust libraries, to attract contributors. |

---

## 15. Glossary

| Term | Meaning in MACBETH |
|---|---|
| **Envelope** | The message as seen by the engines: topic, payload, timestamp, optional key. |
| **Partition** | One append-only log. Ordering is guaranteed inside a partition only. |
| **Offset** | Position of a record in a partition. Assigned sequentially, never reused. |
| **Segment** | A file (`<baseOffset>.log`) holding a contiguous range of records. |
| **Sparse index** | Index with one entry every N bytes, used to start a read close to the target offset. |
| **Stream engine** | Kafka-like semantics: consumer groups, cursors, replay, compaction. |
| **Queue engine** | RabbitMQ-like semantics: leases, ACK / NACK, DLQ. |
| **Lease** | Exclusive, time-limited checkout of a queue message identified by a `LeaseToken`. |
| **Committed watermark** | Highest offset such that every earlier message is ACKed. |
| **DLQ / DLX** | Dead-letter queue, and the exchange that routes into it. |
| **Shadow (device twin)** | Last reported and desired state of a device, kept in the state store. |
| **Tenant** | Isolation unit. Topics, ACLs and quotas are scoped by tenant. |

---

## 16. Call for collaborators

MACBETH is looking for contributors interested in **messaging systems, storage engines, MQTT, .NET performance and Rust**.

Good first issues (once the issue tracker is open):

- Persistent sparse index (`.idx`) with rebuild on open.
- Time index (`.tidx`) and a faster `FindOffsetByTimestamp`.
- MQTT topic and filter tests against the MQTT 5 specification.
- Rust crate `macbeth-core` with the same frame format as the .NET code.
- Aspire AppHost sample.

How to help:

1. Read this README and the decision log.
2. Open an issue describing what you want to work on.
3. Fork, create a branch, add tests, open a pull request.

Areas where we especially need help: **storage durability and crash testing**, **MQTT protocol conformance**, **performance measurements** and **documentation translations**.

---

## 17. License

- The .NET and Rust code of MACBETH is released under the **MIT License**. See [LICENSE](LICENSE).
- The license is permanent: MACBETH will always be MIT, free for private and commercial use with no usage limits, and it will not change.
- Copyright (c) 2026 Francesco Paolo Passaro.

---

## 18. Packages

Version 0.2.2 is on NuGet.org. Each package has its own README (`src/<package>/README.md`, its examples were compiled against the packages), the MIT license expression and symbol packages (`.snupkg`). Install with `dotnet add package Macbeth.Delivery`.

| Package | Purpose |
|---|---|
| `Macbeth.Core` | Envelope, topic matcher, ACL, password hashing, API keys, AES-GCM, state interfaces |
| `Macbeth.Storage.Log` | Segmented append-only log, CRC-32C, compaction, retention |
| `Macbeth.Delivery` | Broker, stream engine, queue lease engine, routing rules |
| `Macbeth.State.Redis` | Presence, deduplication, rate limiting, device shadow (Redis or in memory) |
| `Macbeth.State.Postgres` | The same state services in PostgreSQL |
| `Macbeth.Protocol.Mqtt` | MQTT 3.1.1 and 5 server, 3.1.1 client SDK, TLS and mutual TLS |
| `Macbeth.Orchestra` | Admin panel HTTP API, secrets store (EF Core, Redis, memory) |
| `Macbeth.Iot` | Device topic conventions, gateway with presence and shadows |
| `Macbeth.Services` | Request/reply between microservices with load balancing |
| `Macbeth.Aspire.Hosting` | AppHost extension `AddMacbethServer` |
| `Macbeth.Aspire.Client` | Application extension `AddMacbethClient` with health check |
| `Macbeth.Protocol.Line` | The line protocol shared with the Rust server |
| `Macbeth.Protocol.Amqp` | AMQP 0-9-1 server for RabbitMQ clients |
| `Macbeth.Sdk` | Client SDK for services |

Rust, version 0.2.2 on crates.io (MIT): `macbeth-core`, `macbeth-log`, `macbeth-client` (`cargo add`), `macbeth-server` and `macbeth-cli` (`cargo install`).

Logo: `docs/logo.jpeg` (square, used as NuGet package icon), `docs/logo-black.jpeg` (light backgrounds) and `docs/logo-white.jpeg` (dark backgrounds, selected automatically in the README header).
