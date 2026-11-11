# Error handling

Failures are reported to `onError` and to the observer, with the session or `null` before the session was opened.
Two protocol violations are not reported to `onError` and only reach `onClose` with their status: a fragmented
message that grows past `maxMessageSize` (`1009`) and, with compression enabled, a reserved bit the extension does
not use (`1002`).

| Failure                                          | `onError` receives                        | Logged at |
|--------------------------------------------------|-------------------------------------------|-----------|
| Message the decoder cannot decode                | `MessageDecodeException` with the payload | DEBUG     |
| Exception thrown by a callback or the encoder    | The exception                             | ERROR     |
| Connection reset or WebSocket protocol violation | The exception                             | DEBUG     |
| Callback rejected by the callback executor       | `RejectedExecutionException`              | ERROR     |

By default (`closeOnException` is `false`) the session stays open after a failure of the application, i.e. of a
callback or of the codec, and the failed message is dropped.
With `closeOnException` enabled, an open session is closed with `1007` when its message cannot be decoded and with
`1011` on other server-side failures. A broken connection closes without a close frame, and a protocol violation
closes with its own status whatever the setting, e.g. `1002` for a malformed frame, `1007` for invalid UTF-8 or
corrupted compressed data and `1009` for a message too large.

Independently of this setting, a session whose callback the executor rejects is closed with `1013`. Every callback
the executor rejects after that is dropped, except `onClose`, which still runs, while a callback the executor accepts
again still runs. An exception thrown by `onUpgrade` is answered with `500`, and a send to a session that is already
closed only fails the stage returned by `sendMessageAsync`.
