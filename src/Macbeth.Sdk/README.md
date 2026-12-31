# Macbeth.Sdk

**Client SDK: connect a service to MACBETH in a few lines.**

Publish and subscribe over MQTT with live presence, use queues over HTTP, or talk to a server over the line protocol.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Sdk
```

Requires .NET 10.

## When to use it

You write an application that uses a MACBETH server running elsewhere.

## Features

- `MacbethConnection`: JSON publish, subscribe with wildcards, presence with last will.
- `MacbethQueueClient`: enqueue, dequeue, ACK, NACK, dead-letter replay over the HTTP API.
- `MacbethRustClient`: line protocol client for the Rust and the .NET server.
- `RetryPolicy`, `RateLimiter`, `SpillingPublisher` and `OverflowDrainer` so that messages are queued instead of dropped.

## Publish and subscribe

```csharp
using Macbeth.Sdk;

await using var mb = await MacbethConnection.ConnectAsync("mqtt://localhost:1883", "orders");

await mb.SubscribeAsync("orders/#", message =>
{
    Console.WriteLine(message.Topic);
    return Task.CompletedTask;
});
await mb.PublishAsync("orders/new", new { id = 1 });
```

## Work queue over HTTP

```csharp
using Macbeth.Sdk;

using var queues = new MacbethQueueClient("http://localhost:8080", "your-api-key");
await queues.CreateAsync("jobs");
await queues.EnqueueAsync("jobs/email", new { to = "someone@example.com" });

foreach (var lease in await queues.DequeueAsync("jobs", max: 10))
    await queues.AckAsync("jobs", lease.Token);
```

## Limits

- Delivery is at least once: handlers must cope with a repeated message.
- The rate limiter is per client: between services use a queue.

## Related packages

- `Macbeth.Aspire.Client`: configuration and health check under .NET Aspire
- `Macbeth.Protocol.Mqtt`: the MQTT client used underneath

## Project status

Version 0.2.1 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/sdk.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
