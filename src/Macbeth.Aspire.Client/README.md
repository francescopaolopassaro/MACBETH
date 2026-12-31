# Macbeth.Aspire.Client

**Connect an Aspire application to MACBETH: options and health check.**

Reads the connection string injected by Aspire and registers a health check.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Aspire.Client
```

Requires .NET 10.

## When to use it

An application started by Aspire talks to MACBETH. The example uses the generic host, from the package `Microsoft.Extensions.Hosting`.

## Features

- Options validated at start.
- A TCP health check named `macbeth`.

## Example

```csharp
using Macbeth.Aspire.Client;
using Microsoft.Extensions.Hosting;

var builder = Host.CreateApplicationBuilder(args);
builder.AddMacbethClient("macbeth", o => o.TenantId = "factory-01");
builder.Build().Run();
```

## Limits

- It only checks that the endpoint is reachable. Publish and subscribe with `Macbeth.Sdk`.

## Related packages

- `Macbeth.Aspire.Hosting`: the AppHost side
- `Macbeth.Sdk`: publish and subscribe

## Project status

Version 0.2.1 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/aspire.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
