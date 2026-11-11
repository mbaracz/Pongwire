# Authentication and session context

Configure the Jackson codec, authenticate the upgrade, and use the pub/sub features:

```java
var server = new WebSocketServer<ChatMessage, User>("/chat")
    .configure(config -> config
        .setMessageDecoder(new JsonMessageDecoder<>(ChatMessage.class))
        .setMessageEncoder(new JsonMessageEncoder<>())
    )
    .onUpgrade((request, response) ->
        UpgradeResult.accept(authenticate(request))
    );

server.onOpen(session ->
    server.subscribe(session, "chat").exceptionally(failure -> {
        log.warn("Could not subscribe the session", failure);
        return null;
    })
);

server.onMessage((session, message) ->
    server.publish("chat", message).exceptionally(failure -> {
        log.warn("Could not publish the message", failure);
        return null;
    })
);
```

`UpgradeRequest` gives access to the request path, query parameters, cookies, and headers.

`UpgradeResult.accept(context)` accepts the upgrade and stores the context in the new session, while `UpgradeResult.reject()` ends the upgrade using the configured `UpgradeResponse`.
A rejection has no body and closes the connection, so the server sets its `Connection`, `Content-Length` and
`Transfer-Encoding` headers itself.

The same context is available later through `session.getContext()`.

The library keeps the reference as-is and does not manage the object's mutability.

## Allowed origins

Origins are not checked by default.
A server that authenticates the upgrade with a cookie must restrict them, because a browser attaches the cookie also
when another web page opens the connection (Cross-Site WebSocket Hijacking):

```java
server.configure(config -> config
    .setAllowedOrigins("https://app.example.com")
    .setAllowedOriginPattern(Pattern.compile("https://[a-z0-9-]+\\.preview\\.example\\.com"))
);
```

An origin is accepted if it is in the list or matches the pattern, others get `403`.
Browsers always send `Origin`, native and server clients usually do not, so a request without it is rejected once
origins are checked, unless `setAllowMissingOrigin(true)` allows it.

## Subprotocols

```java
server.configure(config -> config.setSubprotocols("chat.v2", "chat.v1"));
```

The handshake selects the first subprotocol the client requests that the server supports, and
`session.getSubprotocol()` returns it.
Once subprotocols are configured, a client that requests none of them is rejected with `400`.
Without configured subprotocols the server selects none and `getSubprotocol()` returns `null`.
