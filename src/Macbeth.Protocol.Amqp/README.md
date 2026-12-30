# Macbeth.Protocol.Amqp

**AMQP 0-9-1 server, so that RabbitMQ clients can use MACBETH.**

Tested with the official RabbitMQ client for .NET.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Protocol.Amqp
```

Requires .NET 10.

## When to use it

You have applications written with a RabbitMQ client and want them to talk to MACBETH.

## Features

- Queues, exchanges, bindings, publish, consume, ACK and NACK.
- TLS, users and passwords.
- On a cluster any node can be connected to, and queues are replicated.

## Example

```csharp
using Macbeth.Delivery;
using Macbeth.Protocol.Amqp;

using var broker = new MacbethBroker("./data");
await using var server = new AmqpServer(broker, new AmqpServerOptions
{
    Port = 5672,
    Users = new Dictionary<string, string> { ["app"] = "a long password" },
});
server.Start();
await Task.Delay(Timeout.Infinite);
```

## Limits

- It is a subset of AMQP 0-9-1 and of RabbitMQ behaviour: check your features against the manual before migrating.
- In a cluster a message is at most 1 MiB.

## Related packages

- `Macbeth.Delivery`: the broker behind the listener

## Project status

Version 0.2.0 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/amqp.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
