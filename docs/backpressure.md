# Backpressure and limits

## Backpressure

| Policy             | Behavior                                                                                  |
|--------------------|-------------------------------------------------------------------------------------------|
| `BUFFER` (default) | Keeps accepting sends into Netty's outbound buffer while the connection is unwritable.    |
| `REJECT_NEW`       | Fails new sends with `BackpressureException` until the connection becomes writable again. |

`unwritableTimeout` closes connections that stay unwritable for too long. It is disabled by default. It cleans up
stalled connections, it does not cap their buffers: every send accepted under `BUFFER` is held until the timeout fires,
so enough broadcasts within the timeout can still exhaust memory.

With the defaults, `BUFFER` and no `unwritableTimeout`, nothing limits the outbound buffer of a client that stops
reading. Every broadcast or topic message adds to it until the server runs out of memory, so a public server should set
`unwritableTimeout` and keep the rate of its broadcasts in check, or use `REJECT_NEW`.

A message larger than the high write buffer watermark (64 KiB by default) makes the connection unwritable until the
transport took most of it, and Netty counts the encoded frame with its bookkeeping, not the payload alone. Under
`REJECT_NEW` the sends executed meanwhile fail although the client reads fine, so set the high watermark with
`setWriteBufferWaterMark` above the largest message the server sends plus the burst it sends at once.

## Limits

A connection that has not completed the WebSocket handshake within `handshakeTimeout` (10 seconds by default) is
closed. The timeout runs from the TCP accept and covers the TLS handshake.

Upgrade request headers are limited to 8 KiB by default, and so are the request line and a request body. Frames and complete reassembled messages are limited to 1 MiB.

Text messages are accepted by default and binary messages are not. A message of a type that is not accepted closes
the session with `1003`. `setAllowBinaryFrames(true)` accepts binary messages, and `setRespondWithBinaryFrame(true)`
makes the server send binary frames instead of text frames.

Exceeding a WebSocket size limit closes the connection with code `1009`. `maxFrameSize` must not exceed
`maxMessageSize`.
With compression, `maxFrameSize` limits the compressed size on the wire, and a decompressed frame is limited by
`maxMessageSize`.

The number of connections is not limited by default. `maxConnections` caps the open connections and
`maxConnectionsPerAddress` those of one IP address, counted from the TCP accept, and a connection past a limit is
closed right away.
Size them to the memory available. As a starting estimate, a connection holds up to `maxFrameSize` plus
`maxMessageSize` of inbound data, 2 MiB with the defaults, and the compressor and decompressor take a few hundred KiB
more, but with compression the fragments already assembled and the one being inflated can together exceed
`maxMessageSize` before the message is rejected, and each decoded message is copied once more for the decoder.
Outbound data comes on top and is unbounded under the default `BUFFER` policy, see Backpressure. The messages queued
for the callback executor pause the reads at `maxPendingCallbacks`, which the frames already read may overshoot.
TLS adds its own buffers.
