# Macbeth.Core

**Shared types: message envelope, topic matching, access control, password hashing and state interfaces.**

The base package the other MACBETH libraries are built on. It has no dependency on the broker.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Core
```

Requires .NET 10.

## When to use it

You write your own component around MACBETH, or you only need MQTT-style topic matching, an ACL or the state interfaces.

## Features

- `MessageEnvelope`: topic, payload, timestamp and optional key.
- `TopicMatcher`: MQTT topic names and filters (`+`, `#`, `$` rules).
- `TopicAcl`: allow and deny rules per user, action and topic filter.
- `PasswordHasher` (PBKDF2), API keys, sessions, AES-GCM protection of secrets.
- Interfaces for presence, deduplication, rate limiting and device shadow.

## Example

```csharp
using Macbeth.Core;
using Macbeth.Core.Security;

bool hit = TopicMatcher.Matches("sensors/+/temp", "sensors/room1/temp");   // true

var acl = new TopicAcl(defaultAllow: false);
acl.Add(new AclRule("device-1", AclAction.Publish, "sensors/device-1/#", Allow: true));
bool allowed = acl.IsAllowed("device-1", AclAction.Publish, "sensors/device-1/temp");

string stored = PasswordHasher.Hash("a long password");
bool ok = PasswordHasher.Verify("a long password", stored);
```

## Limits

- This package stores and sends nothing: it only defines types and helpers.

## Related packages

- `Macbeth.Delivery`: the broker engine
- `Macbeth.State.Redis`: state services in Redis or memory
- `Macbeth.State.Postgres`: state services in PostgreSQL

## Project status

Version 0.2.0 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/security.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
