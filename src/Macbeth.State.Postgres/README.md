# Macbeth.State.Postgres

**Presence, deduplication, rate limiting and device shadow in PostgreSQL.**

The same interfaces as `Macbeth.State.Redis`, for installations that prefer a relational database. Tested with PostgreSQL 17.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.State.Postgres
```

Requires .NET 10.

## When to use it

You already run PostgreSQL and do not want to add Redis.

## Features

- Creates its tables when asked.
- Retries once after the database closed the connections.

## Also

- Distributed locks with fencing tokens (`ILockStore`), in the table `macbeth_locks`.

## Example

```csharp
using Macbeth.State.Postgres;

await using var state = new PostgresStateStore("Host=localhost;Database=macbeth;Username=macbeth;Password=...");
await state.EnsureSchemaAsync();

bool first = await state.TryMarkAsync("tenant-1", "order-123", TimeSpan.FromMinutes(10));
```

## Limits

- Failover of the database has not been tested.

## Related packages

- `Macbeth.State.Redis`: the same interfaces on Redis

## Project status

Version 0.2.2 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/databases.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
