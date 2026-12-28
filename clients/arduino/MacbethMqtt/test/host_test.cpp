// Host test for MacbethMqtt.h: checks the exact bytes sent. Build with: g++ -std=c++17 -I.. test/host_test.cpp -o host_test
#include <cassert>
#include <cstdio>
#include <cstring>
#include <vector>
#include "MacbethMqtt.h"

// Records written bytes and replays a scripted reply.
struct FakeClient {
  std::vector<uint8_t> sent;
  std::vector<uint8_t> reply;
  size_t pos = 0;
  bool up = true;
  size_t write(const uint8_t* data, size_t n) { sent.insert(sent.end(), data, data + n); return n; }
  int available() const { return pos < reply.size(); }
  int read() { return reply[pos++]; }
  bool connected() const { return up; }
  void stop() { up = false; }
};

static bool same(const std::vector<uint8_t>& got, std::initializer_list<uint8_t> want) {
  std::vector<uint8_t> w(want);
  return got == w;
}

int main() {
  // CONNECT with user and password, keep alive 30, client id "dev1".
  {
    FakeClient c;
    c.reply = {0x20, 0x02, 0x00, 0x00};
    macbeth::Mqtt mqtt(nullptr);
    assert(mqtt.connect(c, "dev1", "u", "p", 30));
    // 10 | remaining 16 | 0004 'MQTT' | 04 | flags C0 (user+pass+clean) | keepalive 001E | 0004 'dev1' | 0001 'u' | 0001 'p'
    assert(same(c.sent, {0x10, 0x16, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0xC2, 0x00, 0x1E,
                         0x00, 0x04, 'd', 'e', 'v', '1', 0x00, 0x01, 'u', 0x00, 0x01, 'p'}));
  }
  // CONNACK refused (return code 5) is a failure.
  {
    FakeClient c;
    c.reply = {0x20, 0x02, 0x00, 0x05};
    macbeth::Mqtt mqtt(nullptr);
    assert(!mqtt.connect(c, "dev1", nullptr, nullptr));
  }
  // PUBLISH QoS 0, retained, topic "a/b", payload "21.5".
  {
    FakeClient c;
    macbeth::Mqtt mqtt(nullptr);
    assert(mqtt.publish(c, "a/b", "21.5", true));
    assert(same(c.sent, {0x31, 0x09, 0x00, 0x03, 'a', '/', 'b', '2', '1', '.', '5'}));
  }
  // Remaining length above 127 uses two bytes (variable-length encoding).
  {
    FakeClient c;
    macbeth::Mqtt mqtt(nullptr);
    std::vector<uint8_t> big(200, 'x');
    assert(mqtt.publish(c, "t", big.data(), big.size()));
    assert(c.sent[0] == 0x30);
    assert(c.sent[1] == (uint8_t)((2 + 1 + 200) % 128 | 0x80));
    assert(c.sent[2] == (uint8_t)((2 + 1 + 200) / 128));
  }
  // SUBSCRIBE to "devices/+/status" with packet id 7, QoS 0.
  {
    FakeClient c;
    macbeth::Mqtt mqtt(nullptr);
    assert(mqtt.subscribe(c, "devices/+/status", 7));
    assert(c.sent[0] == 0x82);
    assert(c.sent[2] == 0x00 && c.sent[3] == 0x07);
    assert(c.sent.back() == 0x00);
  }
  // PINGREQ and DISCONNECT.
  {
    FakeClient c;
    macbeth::Mqtt mqtt(nullptr);
    assert(mqtt.ping(c));
    assert(same(c.sent, {0xC0, 0x00}));
    FakeClient d;
    macbeth::Mqtt m2(nullptr);
    m2.disconnect(d);
    assert(same(d.sent, {0xE0, 0x00}));
    assert(!d.up);
  }
  std::puts("MacbethMqtt host tests: all passed");
  return 0;
}
