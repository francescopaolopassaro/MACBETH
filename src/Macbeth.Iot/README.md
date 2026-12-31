# Macbeth.Iot

**IoT conventions on MACBETH: device topics, presence, commands and device shadow.**

A gateway that follows device status topics and keeps a shadow (desired and reported state) of each device.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Iot
```

Requires .NET 10.

## When to use it

You manage a fleet of devices and need to know who is online and what state they should be in.

## Features

- Tenant and device topic layout (`IotTopics`).
- Presence from device status messages.
- Commands and desired or reported state.

## Example

```csharp
using Macbeth.Delivery;
using Macbeth.Iot;
using Macbeth.State.Redis;

using var broker = new MacbethBroker("./data");
var state = new InMemoryStateStore();              // add the package Macbeth.State.Redis
using var gateway = new IotGateway(broker, state, state);

await gateway.SetDesiredAsync("factory-1", "press-7", """{"speed":3}""");
var shadow = await gateway.GetShadowAsync("factory-1", "press-7");
bool online = await gateway.IsOnlineAsync("factory-1", "press-7");
```

## Limits

- Devices connect through the MQTT listener of `Macbeth.Protocol.Mqtt`; this package does not open a network port.

## Related packages

- `Macbeth.State.Redis`: shared presence and shadows
- `Macbeth.State.Postgres`: the same in PostgreSQL

## Project status

Version 0.2.1 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/iot.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
