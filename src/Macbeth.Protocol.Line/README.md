# Macbeth.Protocol.Line

**The MACBETH line protocol over TCP, the same the Rust server speaks.**

One command per line. The `macbeth` command line tool (Rust crate `macbeth-cli`) and `MacbethRustClient` in `Macbeth.Sdk` use it.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Protocol.Line
```

Requires .NET 10.

## When to use it

You want one client that works against both the .NET and the Rust server, or you script with plain TCP.

## Features

- Log append and read, queues, exchanges, consumer groups, partitioned topics, transactions.
- Token authentication, TLS and mutual TLS.

## Example

```csharp
using Macbeth.Delivery;
using Macbeth.Protocol.Line;

using var broker = new MacbethBroker("./data");
await using var server = new LineServer(broker, new LineServerOptions
{
    Port = 1884,
    Token = "a long random token",
});
server.Start();
await Task.Delay(Timeout.Infinite);
```

## Limits

- Payloads travel as base64 text.

## Related packages

- `Macbeth.Delivery`: the broker behind the listener
- `Macbeth.Sdk`: client for this protocol

## Project status

Version 0.2.2 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/line-protocol.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
