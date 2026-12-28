# macbeth-client

Rust client for the MACBETH server (`macbeth-server`). It speaks the server's line protocol over TCP:
publish and read the log, create work queues, lease, ack, nack, and read queue statistics.
Retry backoff and the bounded overflow publisher come from `macbeth-core`.

License: MIT. See the repository manual `docs/manual/rust-server.html`.
