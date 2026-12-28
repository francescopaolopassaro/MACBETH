// MacbethMqtt.h - tiny MQTT 3.1.1 client for MACBETH on Arduino, ESP32 and other C++ boards.
// MIT licensed, part of MACBETH (MQTT And Cloud Broker for Event Transport Handling).
//
// Works with any network client that offers: connected(), write(const uint8_t*, size_t),
// available(), read(), read(uint8_t*, size_t) and stop(). The Arduino EthernetClient, WiFiClient
// and the ESP32 WiFiClient all do. Keep the header dependency-free: no heap allocation.
#pragma once
#include <stddef.h>
#include <stdint.h>

namespace macbeth {

class Mqtt {
public:
  // Max sizes are fixed so the client never allocates. Adjust for your board.
  static const size_t kMaxPacket = 512;

  explicit Mqtt(void* client) : _client(client) {}

  // Connects with a clean session. Pass nullptr for user and password if the server has no users.
  // Returns true when CONNACK says the connection is accepted.
  template <typename C>
  bool connect(C& client, const char* clientId, const char* user, const char* password, uint16_t keepAliveSeconds = 30) {
    uint8_t body[kMaxPacket];
    size_t n = 0;
    n = putString(body, n, "MQTT");
    body[n++] = 4;                                          // protocol level 3.1.1
    uint8_t flags = 0x02;                                   // clean session
    if (user) flags |= 0x80;
    if (password) flags |= 0x40;
    body[n++] = flags;
    body[n++] = keepAliveSeconds >> 8;
    body[n++] = keepAliveSeconds & 0xFF;
    n = putString(body, n, clientId);
    if (user) n = putString(body, n, user);
    if (password) n = putString(body, n, password);
    if (!sendPacket(client, 0x10, body, n)) return false;

    uint8_t ack[4];
    if (!readExact(client, ack, 4)) return false;
    return ack[0] == 0x20 && ack[1] == 0x02 && ack[3] == 0x00;
  }

  // Publishes at QoS 0 (fire and forget). Optional retain.
  template <typename C>
  bool publish(C& client, const char* topic, const uint8_t* payload, size_t length, bool retain = false) {
    uint8_t body[kMaxPacket];
    size_t n = putString(body, 0, topic);
    if (n + length > kMaxPacket) return false;
    for (size_t i = 0; i < length; ++i) body[n + i] = payload[i];
    return sendPacket(client, uint8_t(0x30 | (retain ? 0x01 : 0x00)), body, n + length);
  }

  template <typename C>
  bool publish(C& client, const char* topic, const char* text, bool retain = false) {
    size_t length = 0;
    while (text[length] != '\0') ++length;
    return publish(client, topic, reinterpret_cast<const uint8_t*>(text), length, retain);
  }

  // Subscribes at QoS 0. The filter may use + and #.
  template <typename C>
  bool subscribe(C& client, const char* filter, uint16_t packetId = 1) {
    uint8_t body[kMaxPacket];
    size_t n = 0;
    body[n++] = packetId >> 8;
    body[n++] = packetId & 0xFF;
    n = putString(body, n, filter);
    body[n++] = 0x00;                                       // requested QoS 0
    return sendPacket(client, 0x82, body, n);
  }

  template <typename C>
  bool ping(C& client) {
    const uint8_t pkt[2] = {0xC0, 0x00};
    return client.write(pkt, 2) == 2;
  }

  template <typename C>
  void disconnect(C& client) {
    const uint8_t pkt[2] = {0xE0, 0x00};
    client.write(pkt, 2);
    client.stop();
  }

private:
  void* _client;

  static size_t putString(uint8_t* out, size_t at, const char* text) {
    size_t len = 0;
    while (text[len] != '\0') ++len;
    out[at] = uint8_t(len >> 8);
    out[at + 1] = uint8_t(len & 0xFF);
    for (size_t i = 0; i < len; ++i) out[at + 2 + i] = uint8_t(text[i]);
    return at + 2 + len;
  }

  template <typename C>
  static bool sendPacket(C& client, uint8_t header, const uint8_t* body, size_t length) {
    uint8_t frame[kMaxPacket + 8];
    size_t n = 0;
    frame[n++] = header;
    size_t remaining = length;                              // MQTT variable-length encoding
    do {
      uint8_t digit = remaining % 128;
      remaining /= 128;
      if (remaining > 0) digit |= 0x80;
      frame[n++] = digit;
    } while (remaining > 0);
    if (n + length > sizeof(frame)) return false;
    for (size_t i = 0; i < length; ++i) frame[n + i] = body[i];
    n += length;
    return client.write(frame, n) == n;
  }

  template <typename C>
  static bool readExact(C& client, uint8_t* buffer, size_t length) {
    size_t got = 0;
    while (got < length) {
      if (!client.available()) {
        if (!client.connected()) return false;
        continue;
      }
      buffer[got++] = uint8_t(client.read());
    }
    return true;
  }
};

}  // namespace macbeth
