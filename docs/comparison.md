# Comparison with other WebSocket servers for Java

Pongwire is a small standalone server. It fits an application that needs WebSocket connections with typed messages,
topics, liveness detection and backpressure, and does not want a web framework for it.
The projects below are older, more widely used and broader, and several of them are the better choice, see
[When to use something else](#when-to-use-something-else).

The table is based on the documentation and the source of the versions named.
"None found" means that neither showed the feature, not that the project says it has none.

| Project               | What it is                                    | Built-in topics                        | Liveness detection                           | Outbound backpressure                                       |
|-----------------------|-----------------------------------------------|----------------------------------------|----------------------------------------------|-------------------------------------------------------------|
| Pongwire              | Standalone library on Netty                   | Yes, with a replaceable broker         | Ping with a Pong timeout                     | Writability callback, reject or buffer policy, timeout      |
| Java-WebSocket 1.6.0  | Standalone library on `java.nio`              | No, broadcast to a collection          | Ping with a Pong timeout                     | `hasBufferedData()` only, the queue is unbounded            |
| Netty 4.2.20          | Network framework                             | None found                             | Idle events, the application sends the pings | `Channel.isWritable()` and write buffer watermarks          |
| Jetty 12.1.15         | Web server and servlet container              | None found                             | Idle timeout, the application sends pings    | Send callback and `setMaxOutgoingFrames`                    |
| Undertow 2.3.27       | Web server                                    | None found                             | Idle timeout, the application sends pings    | Completion callback and a send timeout                      |
| Vert.x 5.2.3          | Toolkit, needs a `Vertx` instance             | SockJS event bus bridge in `vertx-web` | Idle timeout, the application sends pings    | `writeQueueFull`, `drainHandler`, `setWriteQueueMaxSize`    |
| Javalin 7.2.4         | Web framework on Jetty                        | None found                             | Automatic pings without a Pong timeout       | Through the underlying Jetty session                        |
| Spring Framework 7.0.10 | Application framework on a servlet container | STOMP simple broker                    | STOMP and SockJS heartbeats                  | `sendTimeLimit` and `sendBufferSizeLimit`                   |
| Tyrus 2.2.2           | Jakarta WebSocket implementation              | No, broadcast to an endpoint           | Periodic Pong without a timeout              | Send timeout of the Jakarta API                             |

| Project               | permessage-deflate              | HTTP and several paths on the port     | Asynchronous handshake decision              | Client | Minimum Java |
|-----------------------|---------------------------------|----------------------------------------|----------------------------------------------|--------|--------------|
| Pongwire              | Yes, opt-in                     | No, one path and no HTTP               | No, `onUpgrade` is synchronous               | No     | 21           |
| Java-WebSocket 1.6.0  | Yes, opt-in                     | Any path, no HTTP                      | No                                           | Yes    | 8            |
| Netty 4.2.20          | Yes                             | Yes, the application builds it         | Yes, with `WebSocketServerHandshaker`        | Yes    | 8            |
| Jetty 12.1.15         | Yes                             | Yes                                    | Partly, by upgrading from a `Handler`        | Yes    | 17           |
| Undertow 2.3.27       | Yes, opt-in                     | Yes                                    | No dedicated hook                            | Yes    | 11           |
| Vert.x 5.2.3          | Yes                             | Yes                                    | Yes, `webSocketHandshakeHandler`             | Yes    | 11           |
| Javalin 7.2.4         | Not documented                  | Yes                                    | No, `wsBeforeUpgrade` is synchronous         | No     | 17           |
| Spring Framework 7.0.10 | Left to the servlet container  | Yes                                    | No, `HandshakeInterceptor` is synchronous    | Yes    | 17           |
| Tyrus 2.2.2           | Add-on module, based on a draft | In a servlet container                 | None found                                   | Yes    | 11           |

## Notes

- The topics of Spring and Vert.x need a protocol on top of WebSocket and a client library for it, STOMP for Spring
  and SockJS with the bridge client for Vert.x. Pongwire's topics are server-side only: the application decides
  which session is subscribed, and a subscriber receives ordinary messages.
- Javalin and Spring take their backpressure, compression and idle timeout from the container they run on.
- Netty's asynchronous handshake needs the application to drive the handshaker itself. Its
  `WebSocketServerProtocolHandler` has no such hook.
- Undertow 2.4 needs Java 17 and no longer ships the servlet and Jakarta WebSocket modules in its main repository.
  The row describes 2.3.
- Spring's row covers `spring-websocket` on the servlet stack, not WebFlux.

## When to use something else

- The application already runs on Spring, Vert.x, Javalin or a servlet container. Use its WebSocket support.
- The port must also serve HTTP, e.g. a health check or static files, or WebSocket endpoints on several paths.
- Authentication needs non-blocking I/O during the handshake.
- You need a WebSocket client, or browsers that fall back to SockJS or speak STOMP.
- You need a stable API and years of production use. Pongwire is pre-1.0.

## Sources

Each project's own documentation or source at the version named:

- Java-WebSocket: [README and source](https://github.com/TooTallNate/Java-WebSocket/tree/v1.6.0)
- Netty: [source](https://github.com/netty/netty/tree/netty-4.2.20.Final)
- Jetty: [WebSocket server guide](https://jetty.org/docs/jetty/12.1/programming-guide/server/websocket.html)
- Undertow: [source](https://github.com/undertow-io/undertow/tree/2.3.27.Final)
- Vert.x: [core](https://vertx.io/docs/vertx-core/java/) and [web](https://vertx.io/docs/vertx-web/java/) manuals
- Javalin: [source](https://github.com/javalin/javalin/tree/javalin-parent-7.2.4)
- Spring Framework: [WebSocket reference](https://github.com/spring-projects/spring-framework/tree/v7.0.10/framework-docs/modules/ROOT/pages/web/websocket)
  and source
- Tyrus: [documentation](https://eclipse-ee4j.github.io/tyrus-project.github.io/documentation/latest/index/) and
  [source](https://github.com/eclipse-ee4j/tyrus/tree/2.2.2-RELEASE)
