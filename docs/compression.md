# Compression

The permessage-deflate extension (RFC 7692) is off by default.
When enabled, the server negotiates it with every client that offers it and other clients connect without it.

```java
server.configure(config -> config
    .setCompressionEnabled(true)
    .setCompressionLevel(1)
    .setCompressionThreshold(256)
);
```

| Setting                   | Default | Effect                                                              |
|---------------------------|---------|---------------------------------------------------------------------|
| `compressionLevel`        | 6       | Deflate level from 0 (none) to 9 (best).                            |
| `compressionThreshold`    | 0       | Frames with a payload below this size in bytes are sent as they are. |
| `serverNoContextTakeover` | `false` | Resets the server's compression context after every message.         |

Compression runs on the event loop. Level 1 is several times faster than 6 and compresses JSON only a little worse.

## Memory

With context takeover, a connection keeps about 300 KiB of native zlib memory once it compressed a message.
`setServerNoContextTakeover(true)` releases the compressor's memory between messages, and messages then compress
worse.

`maxFrameSize` limits the compressed size of a frame on the wire, and `maxMessageSize` limits the decompressed
message, see [Backpressure and limits](backpressure.md).

## Compression over TLS

Compressed sizes can reveal a secret that is sent in the same compression context as data an attacker chooses,
like CRIME and BREACH do for HTTPS.
Keep secrets and attacker-controlled content out of the same compressed message.
Keep them out of the same context too, unless `serverNoContextTakeover` resets it after every message.
Disable compression when that cannot be guaranteed.

## Negotiation

- An offer with `server_max_window_bits` below 15 is declined, because the JDK's zlib compresses with the full
  window only. The server then negotiates another offer of the request, or none.
- An offer with invalid parameters, e.g. a repeated parameter or window bits outside 8 to 15, is declined the same
  way.
- A `Sec-WebSocket-Extensions` header that violates the grammar of RFC 6455 is rejected with `400`.
