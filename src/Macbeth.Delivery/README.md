# Macbeth.Delivery

**Embeddable broker: work queues, streams, partitioned topics, exchanges, transactions and a Raft cluster.**

The engine of MACBETH. Host it inside your application, or put the protocol packages in front of it.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Delivery
```

Requires .NET 10.

## When to use it

Use a **queue** when each message must be handled by one worker and acknowledged. Use a **stream** when several consumer groups replay the same history. Use a **partitioned topic** for ordering by key with sticky consumer groups. Use an **exchange** to route one publish to several queues.

## Features

- Work queues with leases, ACK, NACK with delay, priorities (0-9), TTL, length limit and dead letters.
- Streams with consumer groups, committed offsets and seek by timestamp.
- Partitioned topics, idempotent producers, transactions.
- Exchanges: direct, topic, fanout, headers and words (AMQP style).
- Replicated cluster with automatic failover (Raft with snapshots).

## Queues

```csharp
using System.Text;
using Macbeth.Core;
using Macbeth.Delivery;

using var broker = new MacbethBroker("./data");

var queue = broker.CreateQueue("orders",
    [new RoutingRule(ExchangeType.Topic, "orders/#")],
    new QueueOptions { MaxDeliveries = 5, DefaultLeaseDuration = TimeSpan.FromSeconds(30) });

broker.Publish(new MessageEnvelope("orders/eu", Encoding.UTF8.GetBytes("order 1"),
    DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()));

foreach (var lease in queue.Dequeue(10))
{
    // handle lease.Message, then:
    queue.Ack(lease.Token);          // or queue.Nack(lease.Token, TimeSpan.FromSeconds(5))
}
```

## Streams and exchanges

```csharp
using Macbeth.Delivery;

using var broker = new MacbethBroker("./data");

var stream = broker.CreateStream("audit");
var batch = stream.Read("billing", maxCount: 100);
stream.Commit("billing", batch.NextOffset);

broker.DeclareExchange("events", ExchangeType.Topic);
broker.CreateQueue("alerts", [new RoutingRule(ExchangeType.Direct, "")]);
broker.Bind("events", "alerts", "alarm/#");
int queues = broker.PublishToExchange("events", "alarm/fire", "now"u8.ToArray());
```

## Limits

- Delivery is at least once: a consumer can get a message again, so make handlers idempotent.
- In a cluster, queues have one leader; spreading queue leaders over the nodes is not implemented.
- A cluster that mixes .NET and Rust nodes replicates queues, exchanges and streams only with `BrokerOptions.Portable` on the .NET nodes; queues made before are converted once with `ConvertQueues()`.

## Related packages

- `Macbeth.Protocol.Mqtt`: MQTT server and client
- `Macbeth.Protocol.Amqp`: for RabbitMQ clients
- `Macbeth.Protocol.Line`: the line protocol shared with the Rust server
- `Macbeth.Orchestra`: admin HTTP API and dashboard

## Project status

Version 0.2.2 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/queues.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
