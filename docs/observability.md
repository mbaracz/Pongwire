# Observer and metrics

## Observer

A `WebSocketServerObserver` is notified about the events of a server. Every method has an empty default, so an
observer overrides only what it needs:

```java
server.observer(new WebSocketServerObserver<>() {
    @Override
    public void sessionClosed(WebSocketSession<ChatMessage, User> session, int code, String reason) {
        log.info("Session closed with {}", code);
    }
});
```

| Method              | Called                                                                              |
|---------------------|-------------------------------------------------------------------------------------|
| `handshakeRejected` | When a handshake request is answered with an HTTP error status, with that status.   |
| `sessionOpened`     | When a session is opened, before `onOpen`.                                          |
| `sessionClosed`     | Once per opened session, after it was removed from the server and before `onClose`. |
| `messageReceived`   | When a message was received and decoded, before `onMessage`.                        |
| `messageSent`       | When a message was written to the connection.                                       |
| `exception`         | When an exception was caught on a connection, with the session or `null`.           |

The observer runs on the connection's event loop, also with a `callbackExecutor`, so it should not block.
An exception it throws is logged and does not affect the session.
A server has one observer.

## Micrometer

`pongwire-micrometer` provides an observer that records the events in a Micrometer registry:

```xml
<dependency>
    <groupId>pl.mbaracz</groupId>
    <artifactId>pongwire-micrometer</artifactId>
    <version>1.0-SNAPSHOT</version>
</dependency>
```

```java
server.observer(new WebSocketServerMetrics<>(registry, Tags.of("server", "chat")));
```

| Meter                          | Type    | Tags     |
|--------------------------------|---------|----------|
| `pongwire.sessions.active`     | Gauge   |          |
| `pongwire.sessions.opened`     | Counter |          |
| `pongwire.sessions.closed`     | Counter | `code`   |
| `pongwire.handshakes.rejected` | Counter | `status` |
| `pongwire.messages.received`   | Counter |          |
| `pongwire.messages.sent`       | Counter |          |
| `pongwire.errors`              | Counter |          |

`code` is the close status code and `status` the HTTP status of the rejection.
The tags passed to the constructor are added to every meter. Give each server its own tags when several servers
share a registry, because meters with the same name and tags are shared.
