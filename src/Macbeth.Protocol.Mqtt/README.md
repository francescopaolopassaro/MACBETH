# Macbeth.Protocol.Mqtt

**MQTT 3.1.1 and 5 server, and a 3.1.1 client, with TLS and mutual TLS.**

Puts an MQTT listener in front of a MACBETH broker, and includes a small MQTT client.

Part of [MACBETH](https://macbeth.digitalsolutions.it/) (*MQTT And Cloud Broker for Event Transport Handling*): a messaging platform with queues, streams, partitioned topics, exchanges, MQTT, AMQP 0-9-1 and clustering, written in .NET and Rust.

## Install

```bash
dotnet add package Macbeth.Protocol.Mqtt
```

Requires .NET 10.

## When to use it

IoT devices or MQTT clients must publish and subscribe.

## Features

- QoS 0, 1 and 2, wildcards, retained messages, last will, persistent sessions.
- MQTT 5: reason codes, message properties, session and message expiry, will delay, subscription options and identifiers, shared subscriptions, topic aliases, receive maximum, maximum packet size, SCRAM-SHA-256.
- Users with hashed passwords, topic ACL, TLS and client certificates.

## Example

```csharp
using Macbeth.Delivery;
using Macbeth.Protocol.Mqtt;

using var broker = new MacbethBroker("./data");
await using var server = new MqttServer(broker, new MqttServerOptions
{
    Port = 1883,
    IpAddress = "127.0.0.1",
});
await server.StartAsync();

await using var client = new MqttClient();
await client.ConnectAsync("127.0.0.1", 1883, "demo");
await client.SubscribeAsync("sensors/#", qos: 1);
await client.PublishAsync("sensors/room1/temp", "21.5"u8.ToArray(), qos: 1);

var message = await client.Messages.ReadAsync();
Console.WriteLine(message.Topic);
```

## Limits

- MQTT 5: no server redirection; a shared subscription is per node. `MqttClient` speaks 3.1.1; for MQTT 5 use a library such as MQTTnet.
- Set users or certificates before listening on a network address.

## Related packages

- `Macbeth.Delivery`: the broker behind the listener
- `Macbeth.Sdk`: a higher level client for services

## Project status

Version 0.2.2 is an early release. The behaviour described here is covered by the automated tests of the repository.
Performance has been measured only on one development machine, and Kafka and RabbitMQ have **not** been measured
against it. Read the [roadmap](https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/ROADMAP.md) before relying on MACBETH in production.

## Links

- Website: https://macbeth.digitalsolutions.it/
- Source code: https://github.com/francescopaolopassaro/MACBETH
- Manual for this package: https://github.com/francescopaolopassaro/MACBETH/blob/main/docs/manual/mqtt-broker.html
- License: MIT, free for private and commercial use. Copyright (c) 2026 Francesco Paolo Passaro.
