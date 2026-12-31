# Macbeth.Aspire.Hosting

**Add MACBETH to a .NET Aspire AppHost.**

The broker can run as a library inside the AppHost, as an existing server, as a Docker container or as the Rust server.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Aspire.Hosting
```

Requires .NET 10.

## When to use it

Your distributed application is orchestrated with Aspire.

## Features

- `AddMacbeth`: embedded broker, no external server.
- `AddExistingMacbeth`, `AddMacbethServer` (container), `AddMacbethRust`.
- `AddMacbethFromConfiguration`: the mode comes from `Macbeth:Mode`.
- `WithMacbeth` passes the connection settings to a project.

## Example

```csharp
using Aspire.Hosting;              // implicit in an AppHost project
using Macbeth.Aspire.Hosting;

var builder = DistributedApplication.CreateBuilder(args);

var macbeth = builder.AddMacbethFromConfiguration("macbeth");   // Macbeth:Mode = Library | Server | Docker | Rust
// builder.AddProject<Projects.MyService>("my-service").WithMacbeth(macbeth);

builder.Build().Run();
```

## Limits

- The Docker mode uses `digitalsolutionsdotit/macbeth-server:0.2.1` (inside the MACBETH repository it builds `docker/Dockerfile.server` instead). The image has been run; the Aspire Docker mode itself has no automated run.

## Related packages

- `Macbeth.Aspire.Client`: the application side

## Project status

Version 0.2.1 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/aspire.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
