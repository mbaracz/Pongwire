# Pongwire

Small WebSocket server for Java, powered by Netty.

Pongwire is pre-1.0 and its API can still change.

## Quick Start

Pongwire is not published to Maven Central yet.
Build it with `mvn install`, which needs JDK 25 or later, and add the core dependency to your project.
The libraries themselves run on Java 21 or later.

```xml
<dependency>
    <groupId>pl.mbaracz</groupId>
    <artifactId>pongwire-core</artifactId>
    <version>1.0-SNAPSHOT</version>
</dependency>
```

Start an echo server:

```java
var server = new WebSocketServer<String, Void>("/chat")
    .configure(config -> config
        .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
        .setMessageEncoder(PlainTextMessageEncoder.INSTANCE)
    )
    .onMessage((session, message) ->
        session.sendMessage("echo: " + message)
    )
    .listen(8080);
```

Connect to:

```text
ws://localhost:8080/chat
```

That's it. No framework, container or application server required.

## Why Pongwire?

- Netty-based
- Typed messages and session context
- Built-in pub/sub
- Heartbeat and idle timeout
- Backpressure handling
- TLS and permessage-deflate
- Graceful shutdown
- RFC 6455, Autobahn-tested

## Conformance

Pongwire is tested with the [Autobahn WebSocket Testsuite](https://github.com/crossbario/autobahn-testsuite)
in the [conformance workflow](.github/workflows/conformance.yml).

| Result        | Cases |
|---------------|------:|
| OK            |   422 |
| NON-STRICT    |     2 |
| INFORMATIONAL |     3 |
| FAILED        |     0 |

The test set excludes group 9, the limit and performance cases with messages of up to 16 MiB, above the default
1 MiB message limit, and the groups 13.3 and 13.5, which require a `server_max_window_bits` below 15 that the JDK's
zlib does not support.
A compressed message whose first fragment inflates to nothing, which RFC 7692 allows, is rejected with `1002` by
Netty's decompressor.

## Comparison

Pongwire is a standalone library with built-in topics, liveness detection and backpressure.
It has one path per server, no HTTP handling and no client.
[How it compares](docs/comparison.md) with Java-WebSocket, Netty, Jetty, Undertow, Vert.x, Javalin, Spring and
Tyrus, and when to use one of them instead.

## Documentation

- [Authentication and session context](docs/handshake.md): the upgrade handler, the session context, allowed origins
  and subprotocols
- [JSON and pub/sub](docs/pubsub.md): the Jackson codec, topics and brokers
- [Threading model](docs/threading.md): where callbacks and codecs run, and the callback executor
- [Error handling](docs/errors.md): what `onError` receives and when a session is closed
- [Backpressure and limits](docs/backpressure.md): slow clients, size limits and memory per connection
- [Operations](docs/operations.md): heartbeat, idle timeout, shutdown and known limitations
- [TLS](docs/tls.md): certificates, client certificates and handshake limits
- [Compression](docs/compression.md): permessage-deflate settings, memory and use over TLS
- [Observer and metrics](docs/observability.md): server events and the Micrometer meters
- [Example application](docs/example.md): a chat server with TLS and authentication, and how to run it
- [Comparison](docs/comparison.md): how Pongwire differs from other WebSocket servers for Java, and when to use them
