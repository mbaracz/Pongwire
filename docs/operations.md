# Operations

## Heartbeat and idle timeout

Heartbeat is disabled by default. When enabled, inbound data delays the next ping, but only a pong received within
`heartbeatTimeout` (10 seconds by default) answers a sent ping.

`idleTimeout` is separate and resets only on successfully decoded text or binary messages. Control frames do not reset
it.

Neither timer is randomized.
Sessions that connected together, e.g. after a restart, reach their idle timeout together, so clients should
reconnect with a random delay.

## Shutdown

`stop()` stops accepting new connections, sends active sessions a `1001` (Going Away) close frame, waits up to
`closeTimeout` (5 seconds by default), then force-closes remaining connections and shuts down the event loops.
`onClose` may still `broadcast` while the server is stopping. With a `callbackExecutor`, `onClose` callbacks can run
after `stop()` returns, so shut the executor down gracefully (`shutdown()` and `awaitTermination()`) after `stop()`.
If the server channel closes unexpectedly, `isRunning()` returns `false`, but `stop()` must still be called to release
the event loops.

## Known limitations

- The server listens on all network interfaces.
- `maxConnectionsPerAddress` counts the address of the TCP peer, so behind a proxy or a load balancer every client
  counts as the proxy. The PROXY protocol is not supported.
- A server has one path, and a request for any other path or without an upgrade is answered with `400`, so the port
  cannot serve a health check.
- `onUpgrade` runs on the event loop and has no asynchronous variant, so it should not block.
