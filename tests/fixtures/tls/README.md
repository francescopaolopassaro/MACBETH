# TLS test fixtures

Fixed test PKI used by the Rust (`macbeth-server`) and .NET (`Macbeth.Integration.Tests`) TLS tests:

- `ca.pem`, `ca-key.pem`: test certificate authority
- `server.pem`, `server-key.pem`: certificate for `localhost`
- `client.pem`, `client-key.pem`: client certificate signed by the test CA

Valid until 30 December 2050 (15:11 UTC). **Test only: never use these keys in production.**
