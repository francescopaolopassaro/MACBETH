# macbeth-core

Core types for [MACBETH](https://github.com/fpassaro/MACBETH) (MQTT And Cloud Broker for Event Transport Handling), written in Rust.

- `Envelope`: the message as the engines see it (topic, payload, timestamp, optional key).
- `topic`: MQTT-style topic names and filters (`+`, `#`, `$` rules).
- `crc`: CRC-32C (Castagnoli).
- `frame`: the on-disk record frame. Byte-compatible with the .NET `Macbeth.Storage.Log` format, so Rust tools can read MACBETH segment files.

```rust
use macbeth_core::{encode_frame, decode_frame, Envelope, matches};

let env = Envelope::new("sensors/room1/temp", b"21.5".to_vec(), 1_700_000_000_000).with_key("room1");
let frame = encode_frame(42, &env).unwrap();
let (record, _len) = decode_frame(&frame).unwrap();
assert_eq!(record.offset, 42);
assert!(matches("sensors/+/temp", &record.envelope.topic));
```

Licensed under the MIT license (see `LICENSE`). Part of the MACBETH project; contributions are welcome.
