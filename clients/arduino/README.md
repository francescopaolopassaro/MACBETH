# MACBETH for Arduino and ESP32

`MacbethMqtt.h` is a dependency-free MQTT 3.1.1 client for MACBETH. It does not allocate on the heap and works with any network client that offers `connected`, `write`, `available`, `read` and `stop`, such as `WiFiClient` on ESP32 or `EthernetClient` on Arduino.

- Publish at QoS 0, optionally retained.
- Subscribe at QoS 0 (wildcards `+` and `#`).
- Keep-alive ping and disconnect.
- Not yet: QoS 1 acknowledgements, TLS. Use a server on a private network until TLS is wired in.

## Install

Copy `MacbethMqtt/MacbethMqtt.h` into your sketch folder, or into a library folder named `MacbethMqtt`. Open `examples/TemperatureNode/TemperatureNode.ino` and set the WiFi and server values.

## Tests on the computer

The byte-level tests run on any C++17 compiler, with no board needed:

    cd MacbethMqtt/test
    g++ -std=c++17 -Wall -Wextra -I.. host_test.cpp -o host_test
    ./host_test

## Status

The header is tested on the computer. The example sketch has not yet been compiled for a board or run against a live server: the Arduino CLI was not available on the development machine.
