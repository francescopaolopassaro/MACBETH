# Macbeth.State.Redis

**Presence, deduplication, rate limiting and device shadow in Redis (or in memory).**

Implements the state interfaces of `Macbeth.Core`.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.State.Redis
```

Requires .NET 10.

## When to use it

Several instances must share this state, or you want an in-memory version for tests and single processes.

## Features

- `RedisStateStore` on StackExchange.Redis.
- `InMemoryStateStore` with the same behaviour.

## Also

- Distributed locks with fencing tokens (`ILockStore`), in Redis or in memory.

## Example

```csharp
using Macbeth.State.Redis;

var state = new InMemoryStateStore();   // or new RedisStateStore(await ConnectionMultiplexer.ConnectAsync("localhost:6379"))

bool first = await state.TryMarkAsync("tenant-1", "order-123", TimeSpan.FromMinutes(10));   // false on a duplicate
await state.SetOnlineAsync("tenant-1", "device-1", TimeSpan.FromSeconds(30));
var limit = await state.TryAcquireAsync("tenant-1", "device-1", limit: 100, window: TimeSpan.FromSeconds(1));
```

## Limits

- The Redis implementation is tested against an in-process stand-in, not yet against a live Redis server.

## Related packages

- `Macbeth.State.Postgres`: the same interfaces on PostgreSQL

## Project status

Version 0.2.2 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/state.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
