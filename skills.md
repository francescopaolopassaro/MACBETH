# MACBETH skills for coding agents

This file teaches a coding agent (Claude Code, Codex, Cursor, Copilot agents and similar) how to use MACBETH in a project. Read it before you add messaging, MQTT, queues, streams or device integration to code.

MACBETH (MQTT And Cloud Broker for Event Transport Handling) is a messaging server with an MQTT facade, a log-based stream, a queue engine and an admin API (Orchestra). The full manual is in `docs/manual/index.html`.

## Exchanges and bindings (.NET and Rust)

Use when the publisher must not know the queues. `DeclareExchange` (direct, topic with MQTT `+`/`#`, fanout, headers), `Bind`, `PublishToExchange` returns the number of queues (0 = dropped). Headers: routing key `k=v,k2=v2`, pattern `all,k=v,..` or `any,k=v,..`. Bind `x:other` for exchange-to-exchange. HTTP `/api/v1/exchanges`; Rust `XDECLARE`, `XBIND`, `XUNBIND`, `XPUB`. Bindings affect only later messages. No message properties, no AMQP.

## Transactions (.NET and Rust, one node)

Use for consume-transform-produce and for messages that must appear together. `broker.BeginTransaction().PublishToTopic(..).Publish(..).CommitOffset(..).Commit(producerId, sequence)`; HTTP `POST /api/v1/transactions`; Rust `TBEGIN`/`TPUB`/`TPPUB`/`TOFFSET`/`TCOMMIT`, clients `RustTransaction` and `macbeth_client::Transaction`. All or nothing, readers never see half, a repeated sequence is ignored. Do not rely on it for: exchanges or queues, mixed-cluster queues, high rates (not measured). Details: `docs/manual/transactions.html`.

## Cluster and failover (.NET and Rust)

Raft cluster of 3 or 5 nodes: `--cluster-id/--cluster-listen/--cluster-peer` (Rust) or `Macbeth:Cluster:*` (.NET, broker with `BrokerOptions.Replicated`), mutual TLS off one machine. Replicated: messages, queues, exchanges, streams, partitioned topics, group offsets, transactions; lease tokens survive failover. Write (and dequeue) on the leader (`ERR not leader <node>`, `NotLeaderException`, HTTP 503); read anywhere; a timeout means "maybe committed". Mixed .NET/Rust clusters (from 0.2.0): `Macbeth:Cluster:Portable=true` (`BrokerOptions.Portable`) on every .NET node, and queues, exchanges, streams and AMQP replicate too; a .NET cluster that already has queues runs `POST /cluster/queues/convert` (`broker.ConvertQueues()`) once, before the first Rust node joins (no way back: back up first). Without it: messages, partitions and transactions only. Prefer a single implementation unless you need both. On loaded or slow machines raise `Macbeth:Cluster:ElectionMs` / `--cluster-election-ms`. Retained messages are replicated by both. Measured, three nodes on one machine: about 7,000-7,900 msg/s with 32 publishers, 750-850 with one. Do not rely on it for: MQTT sessions after failover, compaction by key, more speed by adding nodes. Do not mix 0.2.0 and 0.2.1 nodes. Message logs: set retention or they grow forever — days and size, segment roll by size and age (`Macbeth:Log:RetentionDays|RetentionMegabytes|SegmentMegabytes|SegmentHours`, Rust `--retention-days|--retention-megabytes|--segment-megabytes|--segment-hours`), also in a cluster. Retention removes unconsumed messages too, also from .NET queues (Rust queues are separate and untouched). A node replaced with an empty data directory gets the state from the leader (Rust: also remove `<data>.raft` and the other `<data>.*`). Snapshot every 10,000 entries: `--cluster-snapshot-entries` (Rust), `Macbeth:Cluster:SnapshotEntries` (.NET). Upgrade all nodes together. Members change online, one at a time, on the leader: start the new node with `--cluster-join` (`Macbeth:Cluster:Join=true`) and the members as peers, then `CLUSTER ADD <node> <host:port>` (Rust) or `POST /cluster/nodes` / `ClusterNode.AddNode` (.NET, admin); `CLUSTER REMOVE <node>` / `DELETE /cluster/nodes/<node>`, then stop it. Replace a dead machine under a new name. Simulation-tested, never run across real machines. Details: `docs/manual/cluster.html`.

## Throughput (measured, one development machine, durable QoS 1 MQTT, 100 bytes)

About 1,200-1,700/s with one publisher waiting for each acknowledgement, 7,700-9,200/s with 32 (group commit). Get throughput from concurrency or BULK, not from one sequential publisher. Kafka and RabbitMQ have not been measured: never claim MACBETH is faster.

## Partitioned topics and consumer groups (.NET and Rust)

Use for events that must stay in order per entity (key = customer, device, order) and be processed by several workers in parallel.

- .NET: `broker.CreatePartitionedTopic(name, n)`, `Publish(envelope, producerId, sequence)`, `Join`, `Heartbeat`, `Poll`, `Commit`, `Leave`, `Lag`; HTTP under `/api/v1/partitioned`.
- Rust server: `PCREATE`, `PPUB`, `PJOIN`, `PBEAT`, `PPOLL`, `PCOMMIT`, `PLEAVE`, `PLAG`, `PCOMPACT`; clients `MacbethRustClient` and `macbeth_client::Client`.
- Same key, same partition (FNV-1a 32 modulo count). On `rebalance` (409 / `ERR rebalance`) join again. Delivery is at least once: handlers must be idempotent.
- Idempotent producer: one message in flight, a sequence that only grows, also across producer restarts.
- Do not rely on it for: failover without a cluster, changing the partition count, MQTT publishing into it.

## Long polling, growing topics, metrics (.NET and Rust)

- Wait up to 30 s instead of polling in a loop: `DequeueAsync`, `PollAsync`, `?waitSeconds=`, `QDEQ q max waitMs`, `PPOLL t g m gen max waitMs`.
- Partitions can be added (`AddPartitions`, `PGROW`, HTTP `PUT .../partitions`), never removed; keys may move. Rebalancing is sticky; every change still needs the new generation.
- Prometheus metrics: .NET `GET /api/v1/metrics` (API key), Rust `--metrics-port` (bearer token). Queue depth and dead letters, group lag, partition lag (`macbeth_partition_lag{topic,group}`), log bytes on disk, leader. Rates: `rate()` over the counters. No latencies.

## Aspire

`var macbeth = builder.AddMacbethFromConfiguration("macbeth");` then `.WithMacbeth(macbeth)` on each service. `Macbeth:Mode`:

- `Library` (default): broker inside the AppHost, nothing to install; development and tests only. `MACBETH_HTTP`, `MACBETH_API_KEY`.
- `Server`: an existing server; set `Macbeth:MqttUrl`, `HttpUrl`, `ApiKey` or `Tcp`, `Token`, `MqttUser`, `MqttPassword`. Choose this for shared and production environments.
- `Docker`: .NET server container with generated credentials. Run by a test when `MACBETH_TEST_DOCKER=1`.
- `Rust`: local Rust process, `MACBETH_TCP`, `MACBETH_TOKEN`.

## Designing an architecture on MACBETH

Good fit today (single node or cluster):

| Pattern | How |
|---|---|
| IoT / smart home telemetry and commands | MQTT: one client id per device, retained state topics, last will for offline detection, ACL per user |
| Background jobs between services | A queue with a dead-letter topic; handlers idempotent (delivery is at least once) |
| Event log with replay | Append to a stream, consumer groups with committed offsets, compaction by key for latest state |
| Events that must survive the loss of a node | Cluster of 3, write to the leader, subscribe anywhere |
| Ordered events per entity, parallel workers | Partitioned topic keyed by entity, one consumer group per service |
| Protecting a saturated target | `SpillingPublisher` / overflow queue, then drain; rate limit only per client |

Choose something else (for now) when you need compaction in a replicated cluster, scaling queues by adding nodes, or a managed cloud service. See `docs/ROADMAP.md`.

Which server: both have the HTTP admin API. The .NET broker (`src/Macbeth.Server`) adds embedding in an application; the Rust `macbeth-server` is the small standalone one. Both have MQTT QoS 2, persistent sessions, transactions and cluster mode.

## Choose the right tool

| You need | Use |
|---|---|
| A .NET service that publishes or subscribes | `Macbeth.Sdk` (`MacbethConnection`) |
| A device or script that speaks MQTT | Any MQTT 5 or 3.1.1 client on port 1883 |
| Only one worker at a time (a job, a device command) | A distributed lock, `POST /api/v1/state/locks/{name}` |
| Live service presence and health | `Macbeth.Sdk` (automatic) and `GET /api/v1/services` |
| Admin actions (secrets, cluster, ACL, users) | The HTTP API under `/api/v1` |
| A Rust service | `rust/crates/macbeth-core` and `macbeth-log`, or the text protocol of `macbeth-server` |

## Connect a .NET service

```csharp
await using var mb = await MacbethConnection.ConnectAsync("mqtt://localhost:1883", "orders");
await mb.SubscribeAsync("shop/orders/#", m => { Console.WriteLine(m.Text); return Task.CompletedTask; });
await mb.PublishAsync("shop/orders/created", new { id = 42 });
```

- The URL is `mqtt://user:password@host:port`. User and password are optional.
- The service announces itself on `services/{service}/{instance}/status` with a heartbeat. Dispose the connection to announce `offline`.
- Publishing and subscribing use QoS 1.
- Strings and byte arrays go as-is; other objects go as JSON.

## Connect any other client (MQTT)

- Protocol: MQTT 5 and 3.1.1, port `1883` by default.
- Topics: no wildcards in publish topics. Subscriptions may use `+` and `#`.
- Retained messages are kept for late subscribers and survive a restart (.NET and Rust); in a cluster each node keeps its own, they are not replicated.
- One connection per client id: a new CONNECT with the same id closes the older one. Give every device its own id.
- A last will is published only for an accepted login, and only on a topic the client may publish to.
- Use QoS 1 for events you must not lose, QoS 2 when a repeat matters. Delivery uses the lower of publish and subscription QoS.
- With clean session off, messages wait while a client is away and unacknowledged ones are sent again (1000 per client, oldest dropped).

## MQTT 5 (.NET and Rust, from 0.2.1)

Choose it when a message needs metadata (content type, response topic and correlation data for request/reply, user properties such as trace ids), an expiry, a session that ends after a set time, a delayed will, "no local", or a client that limits messages in flight. Works across both servers, restarts and clusters. Both servers also have shared subscriptions (`$share/group/filter`: one member gets each message), subscription identifiers, topic aliases both ways and SCRAM-SHA-256 enhanced authentication (verifier: `macbeth-server --hash-password --scram` or `PasswordHasher.HashScram`); these are in 0.2.2. Do not rely on it for: seeing the properties over the line protocol, HTTP or AMQP (they are in the log, but those replies give topic, payload and key only), or one shared group across several cluster nodes (connect the group to one node). `Macbeth.Sdk` and `MqttClient` speak 3.1.1: use a library such as MQTTnet for MQTT 5. Details: `docs/manual/mqtt5.html`.

## Distributed locks (.NET and Rust, from 0.2.1)

`POST /api/v1/state/locks/{name}` `{"tenant","owner","ttlSeconds"}` → 200 with `token`, or 409; the same request renews; `DELETE ...?tenant=&owner=` releases; `GET ...?tenant=` shows the holder. It is a lease: renew early, stop on 409, and pass the fencing `token` to the protected resource so that it refuses older ones. Use PostgreSQL (or Redis with persistence) when more than one server must agree; in memory it covers one server, and a cluster node without a database answers 503. Do not rely on it for: correctness without the token check, waiting in line (there is none). Details: `docs/manual/locks.html`.

Also (from 0.2.2): `"waitMs"` up to 60000 waits in turn; line protocol `LOCK tenant name owner ttlMs [waitMs]` / `UNLOCK`; `MacbethRustClient.AcquireLockAsync` (renews itself, `Lost` token) and `macbeth_client::Client::lock`; a cluster without a database keeps the locks in its replicated log (ask the leader; keep node clocks in sync).

## Compaction on a schedule (.NET and Rust, from 0.2.1)

`Macbeth:Log:CompactionIntervalSeconds` (.NET; not set: with every retention check; 0: never) and `--compaction-interval-seconds` (Rust; default 0, off). Main log, one node only, not in a cluster. It removes older records of a key also when nobody has read them: use it for "latest state" topics, never for events that all matter and carry a key.

Compaction is by topic and key; on .NET it never removes a message a queue has not acknowledged. In 0.2.1 and older it can: upgrade to 0.2.2, or with keyed messages in .NET queues set `Macbeth:Log:CompactionIntervalSeconds=0`. Upgrading is one way: a log with MQTT 5 properties written by 0.2.2 cannot be read by 0.2.1.

## Call the HTTP API

The `/api/v1` endpoints are the same on both servers: messaging, streams, retained messages, ACL, services, tenant state (`/api/v1/state/...`), login, secrets, platform. On Rust: `--http-port 8080 --api-key-file admin.key` (sent as `X-Api-Key`); the database for accounts, secrets and tenant state is the customer's choice, PostgreSQL or Redis, on both servers: `--setup` (either server; the file is read by both), or `--secrets-postgres-file f --state-postgres-file f` / `--secrets-redis host:port --state-redis host:port` with `--master-key-file key` (32 bytes base64); .NET also takes `ConnectionStrings:postgres|redis` for tenant state. Without a database all of it is in memory and lost on restart. With the same master key the two servers can share one database (PostgreSQL tested for real, Redis with a stand-in). ACL changes over HTTP are kept and replicated (send them to the leader). The login lockout (5 wrong passwords per user and address) is kept in that database, so it holds across restarts and nodes. Do not rely on: TLS to Redis from Rust (none). See `docs/manual/databases.html`. Details: `docs/manual/http.html`.

HTTPS is off by default. Turn it on with your certificate, or let the server make a self-signed one: .NET `Macbeth__Https__Auto=true --urls https://…` (file `<data>/tls/http.pem`), Rust `--http-tls-auto [--http-tls-name host]` (file `<data>.tls/http.pem`); clients must trust that file (`macbeth … --tls-ca`). For browsers of other people use a certificate from a real authority.

To log in (both servers):

1. Log in: `POST /api/v1/auth/login` with `{"username":"...","password":"..."}`. The response has `token` and `mustChangePassword`.
2. Send the token as `Authorization: Bearer <token>`, or an API key as `X-Api-Key: <key>`.
3. If `mustChangePassword` is true, every call returns **423**. Change the password first with `POST /api/v1/auth/password`.
4. `Reader` keys and sessions can only use GET. Writes need `Admin`.

Common endpoints:

| Method and path | Purpose |
|---|---|
| `GET /api/v1/health` | Health (public) |
| `GET /api/v1/services` | Services and live instances |
| `GET /api/v1/streams`, `POST /api/v1/streams` | Streams |
| `GET /api/v1/queues`, `POST /api/v1/queues` | Queues |
| `POST /api/v1/messages` | Publish a message |
| `GET /api/v1/secrets`, `PUT /api/v1/secrets/{name}` | Named secrets (values are never returned) |
| `GET /api/v1/platform/nodes`, `GET /api/v1/platform/pods` | Cluster view (kubectl or oc) |

The full list is in `docs/manual/`.

## Rules for agents

- Always add or update the matching page in `docs/manual/` when you add a feature.
- Never put passwords or keys in code, logs or the repository. Store them with `PUT /api/v1/secrets/{name}` or in configuration.
- Keep the default `admin` / `admin` account out of any production setup. Change it before you expose the server.
- Topic and service names: letters, digits, `/`, `.`, `_`, `-`. No spaces and no wildcards in publish topics.
- Use one `MacbethConnection` per process and instance. Dispose it when the service stops.
- Test against a local server with `dotnet run --project src/Macbeth.Server`, or in-process with `MacbethBroker` and `MqttServer` as the integration tests do.

## MQTT session expiry (.NET and Rust)

Kept sessions (clean session off) stay forever unless `Macbeth:Mqtt:SessionExpiryHours` / `--mqtt-session-expiry-hours` is set. Set it when client ids are not stable, or abandoned sessions fill the session limit.

## Queue limits (.NET and Rust)

Per queue: TTL (`QueueOptions.MessageTtl`, HTTP `messageTtlSeconds`, `ttl=<ms>`), maximum waiting messages (`MaxLength`, `maxLength`, `max=<n>`; past it the oldest of the lowest priority is dead-lettered), dead-letter topic. In the sources, not in 0.2.1: `overflow=reject` (`RejectWhenFull`) makes a full queue refuse direct publishes (`ERR queue full`; routed messages are still taken), and `QSET` / `PUT /api/v1/queues/{name}` / `SetQueueOptions` change the options of a live queue. Details: `docs/manual/queues.html`.

## Queues, tenants and retry (.NET)

- Queues: `MacbethQueueClient` (`CreateAsync`, `EnqueueAsync`, `DequeueAsync`, `AckAsync`, `NackAsync`, `ReplayDeadLettersAsync`). Delivery is at least once: make handlers idempotent.
- Tenants: pass `tenant:` to `MacbethConnection.ConnectAsync`. Topics and presence are scoped under `tenants/{tenant}/...`.
- Bulk writes: `PublishManyAsync(messages, maxInFlight)` keeps a fixed number of publishes in flight.
- Retry: `RetryPolicy.ExecuteAsync` (exponential backoff with jitter, transient errors only).
- Rate limit: `RateLimiter` paces one client's outbound calls. Between services, use `SpillingPublisher` (retry, then a bounded overflow queue) when a target is near saturation, and run `OverflowDrainer.RunAsync` to deliver the overflow later.

## Rust client (macbeth-client)

- `Client::connect(addr)`, then `publish`, `read`, `create_queue`, `queue_enqueue`, `queue_dequeue`, `queue_ack`, `queue_nack`, `queue_stats`, `queue_replay`.
- `with_retry` for transient I/O errors; `publish_with_overflow` for a bounded overflow queue.

## Rust server (`macbeth-server`)

Run `cargo run -p macbeth-server -- --data ./data` from `rust/`. It serves a line protocol (port 1884) and MQTT 5 / 3.1.1 (port 1883). The .NET server serves the same line protocol when `Macbeth__Line__Port` is set (`Macbeth__Line__Token` to listen on the network; `docs/manual/line-protocol.html`), so choose the server for its other features, not for the client. Details: `docs/manual/rust-server.html`.

Security: `--token-file` or `MACBETH_TOKEN` (line protocol, `AUTH`), `--tls-cert`/`--tls-key`/`--client-ca`; the server refuses network binding without authentication. .NET: `new RustConnectionOptions(token, UseTls: true)`; Rust: feature `tls`, `Client::connect_tls`.

MQTT: QoS 0/1/2, wildcards, retained, last will, persistent sessions (in `<data>.sessions`). Options: `--mqtt-users`, `--mqtt-acl`, `--mqtt-tls-cert`, `--mqtt-tls-key`, `--mqtt-client-ca` (mutual TLS).

Line protocol and .NET `MacbethRustClient`:

| Need | Command | .NET |
|---|---|---|
| Append and read | `PUB`, `READ`, `READ AT <ms>` | `PublishAsync`, `ReadAsync`, `ReadAtAsync` |
| Bulk with progress | `BULK <topic> <count>` | `BulkPublishAsync` |
| Work queues | `QCREATE <q> <max deliveries> <lease ms> [dead-letter topic] [ttl=<ms>] [max=<messages>] [overflow=reject]`, `QSET` (same words), `QPUB`, `QDEQ`, `QACK`, `QNACK`, `QSTATS`, `QREPLAY` | `CreateQueueAsync`, `Queue*Async` |
| Consumer groups | `GREAD`, `GCOMMIT`, `GLAG`, `GROUPS` | - |
| Maintenance | `RETAIN`, `COMPACT` | - |
| State | `DEDUP`, `PRESENCE`, `RATE` | - |

Queues are durable (journal per queue). `DEDUP` and `PRESENCE` are in memory and reset on restart.

## Change the master key (.NET and Rust)

Stop the servers on the database, then `Macbeth.Server --rotate-master-key new.key` or `macbeth-server --rotate-master-key new.key` (same switches as the server for the database). There is no rotation with the servers running. See `docs/manual/databases.html`.

## Administration pages (.NET and Rust)

`/admin.html` on the HTTP port (Rust: `--http-port`): sign-in, dashboard (queues, rates, lag, CPU, memory) and configuration of queues, exchanges, streams, partitioned topics, access rules, secrets, and users: add, temporary password, role, removal. Point people there for looking and manual changes; automate with the HTTP API, not the pages. `GET /api/v1/metrics/history` holds at most one hour of one node, in memory: use Prometheus (`/api/v1/metrics`) for monitoring and alerts. `MACBETH_ADMIN_PASSWORD` sets the first password of `admin` (needed to sign in from another machine). Charts have a refresh button. CPU and memory of the Rust server on macOS are implemented but have not been run on a Mac.

## RabbitMQ clients (AMQP 0-9-1)

Both servers: `--amqp-port 5672 --amqp-users users.txt` (Rust), `Macbeth__Amqp__Port` and `Macbeth__Amqp__Users__<name>` (.NET). Use it to move an application that speaks to RabbitMQ without rewriting it: default, direct, fanout, topic, headers exchanges, acks, prefetch, confirms, mandatory, priorities, TTL, max length, dead-letter exchange, exclusive and auto-delete queues. On a three-node cluster (all .NET or all Rust) start it on every node with `--amqp-peer n1=host:port` (`Macbeth__Amqp__Peers__n1`): clients connect to any node and confirmed messages survive the loss of one; messages are then at most 1 MiB and one leader serves all queues, so do not expect throughput to grow with nodes. Do not use AMQP when you need: several virtual hosts or permissions per user, `tx.*`, per-message expiration, `x-single-active-consumer`, or RabbitMQ's management API. Tested with `RabbitMQ.Client` for .NET only. Details: `docs/manual/amqp.html`.

## From a terminal

`macbeth` (`cargo build --release -p macbeth-cli` in `rust/`) works with both servers over the line protocol: `macbeth ping|publish|read|tail|queue ...|exchange ...|topic ...|group ...|cluster ...|raw ...`; `--server`, `--token-file` or `MACBETH_TOKEN`, `--tls-ca`. Use it in scripts and for operations; `user` and `secret` use the HTTP API (`--http url --api-key-file f`). Users: `PUT/DELETE /api/v1/users/{name}` (Admin or Reader, administrators only). Details: `docs/manual/cli.html`.

## Build and test

```bash
dotnet build MACBETH.sln
dotnet test MACBETH.sln
cd rust && cargo build -p macbeth-server && cargo test --workspace
```

## Known limits (say so when you rely on them)

- The line protocol differs in one way: queue offsets are main-log offsets on .NET and the queue's own on Rust.
- On port 1884 the token is administrator. Give applications a user instead (`LOGIN name password`; `Macbeth:Line:Users` / `--line-users`): it may do only what an ACL rule grants (queues are `$queue/name`, exchanges `$exchange/name`, locks `$lock/tenant/name`) and cannot manage the server. See `docs/manual/line-protocol.html#users`.
- A cluster has one leader and one log by default: failover, not write scaling. No compaction in a cluster.
- Write scaling for partitioned topics only: start every node with partition groups (`--cluster-partition-groups N`, `Macbeth__Cluster__PartitionGroups=N`; same N everywhere, fixed at creation). Each partition then has its own leader (`CLUSTER PARTITIONS <topic>`, `GET /cluster/partitions/{topic}`); publish there, or without key to any node. Transactions then cannot include partitioned messages; consumer polls still go to the cluster leader. The speed-up has not been measured: do not quote one.
- Only the publish figures above have been measured (no consume, no load over time).
- Docker images have been run on one Docker host (amd64), not on Kubernetes or arm64.
- Arduino and Raspberry clients are early; check their status in `docs/manual/` before you rely on them.

## Install and run

NuGet `Macbeth.*` 0.2.2 (`dotnet add package Macbeth.Delivery`); crates.io `cargo install macbeth-server macbeth-cli`, `cargo add macbeth-client`; images `digitalsolutionsdotit/macbeth-server` (.NET) and `digitalsolutionsdotit/macbeth-server-rust`, tag `0.2.1`, amd64 only, each with its own Redis inside (not for sharing state between containers: give several nodes an external Redis, `ConnectionStrings__redis` on .NET or `MACBETH_REDIS` on Rust, from the first start). Ports: 8080 pages and API, 1883 MQTT (.NET, needs a user), 1884 line protocol (Rust). The first password of `admin` is in `docker logs`. Commands: `README.md`, Installation.
