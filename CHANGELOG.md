# Changelog

Pongwire follows [Semantic Versioning](https://semver.org/).
Until 1.0.0 a minor release can change the public API, and a patch release only fixes bugs.

## 0.9.0 (2026-12-05)

The first release.

- `pongwire-core`: a WebSocket server on Netty with typed messages and a session context, an upgrade handler for
  authentication, topics with a pluggable broker, heartbeat and idle timeout, backpressure policies and limits,
  TLS with client certificates, permessage-deflate, an observer for server events and a graceful shutdown.
- `pongwire-jackson`: a JSON message encoder and decoder based on Jackson.
- `pongwire-micrometer`: Micrometer meters for a server.
