# Macbeth.Orchestra

**Admin HTTP API and web pages for a MACBETH broker: queues, streams, ACL, secrets, login and cluster.**

Minimal API endpoints you map into an ASP.NET Core application.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

Includes the administration pages (`MapMacbethUi()`, then open `/admin.html`): dashboard and configuration of queues, exchanges, streams, access rules and secrets. See the [manual](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/admin.html).

## Install

```bash
dotnet add package Macbeth.Orchestra
```

Requires .NET 10.

## When to use it

You host the broker yourself and want to administer it over HTTP. If you only need a ready server, run the server of the repository.

## Features

- REST endpoints for messaging, queues, streams, retained messages, ACL and services.
- Login with forced change of the default password and lockout after repeated failures.
- Encrypted secrets in PostgreSQL, Redis or memory.
- Pages for the cluster and for Kubernetes or OpenShift logs.

## Endpoints

| Method | What it maps |
|---|---|
| `MapMacbethOrchestra()` | admin API under `/api/v1` |
| `MapMacbethAuth()` | login and users |
| `MapMacbethState()` | presence, deduplication, shadow |
| `MapMacbethUi()` | the web pages |

The endpoints need services registered in the application; the complete wiring is in
[`src/Macbeth.Server/Program.cs`](https://github.com/francescopaolopassaro/MACBETH/blob/main/src/Macbeth.Server/Program.cs).

## Limits

- Serve it over HTTPS when it is reachable from the network.
- The Kubernetes and OpenShift pages have not been run against a live cluster.

## Related packages

- `Macbeth.Delivery`: the broker being administered

## Project status

Version 0.2.0 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/http.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
