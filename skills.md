# MACBETH skills for coding agents

This file teaches a coding agent (Claude Code, Codex, Cursor, Copilot agents and similar) how to use MACBETH in a project. Read it before you add messaging, MQTT, queues, streams or device integration to code.

MACBETH (MQTT And Cloud Broker for Event Transport Handling) is a messaging server with an MQTT facade, a log-based stream, a queue engine and an admin API (Orchestra). The full manual is in `docs/manual/index.html`.

## Choose the right tool

| You need | Use |
|---|---|
| A .NET service that publishes or subscribes | `Macbeth.Sdk` (`MacbethConnection`) |
| A device or script that speaks MQTT | Any MQTT 3.1.1 client on port 1883 |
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

- Protocol: MQTT 3.1.1, port `1883` by default.
- Topics: no wildcards in publish topics. Subscriptions may use `+` and `#`.
- Retained messages are kept for late subscribers.
- Use QoS 1 for events you must not lose. QoS 2 is accepted, but outbound delivery is capped at QoS 1.

## Call the HTTP API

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

## Queues, tenants and retry (.NET)

- Queues: `MacbethQueueClient` (`CreateAsync`, `EnqueueAsync`, `DequeueAsync`, `AckAsync`, `NackAsync`, `ReplayDeadLettersAsync`). Delivery is at least once: make handlers idempotent.
- Tenants: pass `tenant:` to `MacbethConnection.ConnectAsync`. Topics and presence are scoped under `tenants/{tenant}/...`.
- Bulk writes: `PublishManyAsync(messages, maxInFlight)` keeps a fixed number of publishes in flight.
- Retry: `RetryPolicy.ExecuteAsync` (exponential backoff with jitter, transient errors only).
- Rate limit: `RateLimiter` paces one client's outbound calls. Between services, use `SpillingPublisher` (retry, then a bounded overflow queue) when a target is near saturation, and run `OverflowDrainer.RunAsync` to deliver the overflow later.

## Rust client (macbeth-client)

- `Client::connect(addr)`, then `publish`, `read`, `create_queue`, `queue_enqueue`, `queue_dequeue`, `queue_ack`, `queue_nack`, `queue_stats`, `queue_replay`.
- `with_retry` for transient I/O errors; `publish_with_overflow` for a bounded overflow queue.

## Rust server (line protocol, not MQTT)

- Run `macbeth-server --data ./data --port 1884` from `rust/`.
- .NET: `MacbethRustClient.ConnectAsync(host, 1884)`, then `PingAsync`, `PublishAsync(topic, bytes)`, `ReadAsync(from, max)`.
- Log: PUB and READ. Work queues: QCREATE, QPUB, QDEQ, QACK, QNACK, QSTATS, QREPLAY (in memory). .NET: `CreateQueueAsync`, `QueueEnqueueAsync`, `QueueDequeueAsync`, `QueueAckAsync`, `QueueNackAsync`, `QueueStatsAsync`. No auth, no TLS, no tenants yet. See docs/manual/rust-server.html.

## Build and test

```bash
dotnet build MACBETH.sln
dotnet test MACBETH.sln
cd rust && cargo test
```

## Known limits (say so when you rely on them)

- Clustering is not finished: one broker node per deployment.
- The Rust server has no MQTT, authentication or TLS yet.
- Docker images and Kubernetes deployment have not been run on a live daemon or cluster.
- Arduino and Raspberry clients are early; check their status in `docs/manual/` before you rely on them.
