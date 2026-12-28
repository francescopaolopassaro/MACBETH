// MACBETH temperature node for Arduino / ESP32 with WiFi.
// Publishes a reading every 10 seconds on devices/<id>/telemetry (QoS 0, retained for the last value).
// Edit the settings below. Requires the MacbethMqtt.h header from clients/arduino/MacbethMqtt.
#include <WiFi.h>
#include "MacbethMqtt.h"

const char* WIFI_SSID = "your-wifi";
const char* WIFI_PASSWORD = "your-password";
const char* MACBETH_HOST = "192.168.1.10";   // the machine running Macbeth.Server
const int MACBETH_PORT = 1883;
const char* DEVICE_ID = "living-room-1";
const char* MQTT_USER = nullptr;              // set when the server has MQTT users
const char* MQTT_PASSWORD = nullptr;

WiFiClient net;
macbeth::Mqtt mqtt(nullptr);

float readTemperature() {
  // Replace with your sensor. This returns a fixed value for the example.
  return 21.5;
}

void connectMqtt() {
  while (!net.connected()) {
    if (net.connect(MACBETH_HOST, MACBETH_PORT) && mqtt.connect(net, DEVICE_ID, MQTT_USER, MQTT_PASSWORD, 30)) {
      Serial.println("Connected to MACBETH");
      return;
    }
    Serial.println("MACBETH not reachable, retrying in 5 seconds");
    delay(5000);
  }
}

void setup() {
  Serial.begin(115200);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  while (WiFi.status() != WL_CONNECTED) delay(500);
  connectMqtt();
}

void loop() {
  if (!net.connected()) connectMqtt();

  char topic[64];
  snprintf(topic, sizeof(topic), "devices/%s/telemetry", DEVICE_ID);
  char text[16];
  snprintf(text, sizeof(text), "%.1f", readTemperature());
  mqtt.publish(net, topic, text, true);

  mqtt.ping(net);
  delay(10000);
}
