# Macbeth.Services

**Request and reply between microservices, with load balancing over queues.**

Instances of a service share one request queue; a caller gets the answer of one of them.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Services
```

Requires .NET 10.

## When to use it

A service must call another and wait for the result without HTTP or service discovery.

## Features

- Competing instances balance the load.
- Time out on the caller side; errors are returned to the caller.

## Example

```csharp
using Macbeth.Delivery;
using Macbeth.Services;

using var broker = new MacbethBroker("./data");
using var stop = new CancellationTokenSource();

var host = new ServiceHost(broker, "pricing", (request, ct) => Task.FromResult("42"));
var running = host.RunAsync(stop.Token);

var client = new ServiceClient(broker, "web-1");
string answer = await client.CallAsync("pricing", "{}", TimeSpan.FromSeconds(5));
```

## Limits

- Host and caller use the same broker instance or cluster.
- A request can be handled more than once after a failure.

## Related packages

- `Macbeth.Delivery`: the broker carrying requests and replies

## Project status

Version 0.2.2 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/services.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
