# Threading model

Callbacks run on the session's Netty event loop by default, so they should not block.

Use `callbackExecutor` to move `onOpen`, `onMessage`, `onWritabilityChanged`, and `onClose` to another executor:

```java
ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

server.configure(config -> config.setCallbackExecutor(executor));
```

- Callbacks for the same session are still executed one at a time and in order. Different sessions may run concurrently.
- `onError` always runs on the Netty event loop.
- `sendMessage` and `sendMessageAsync` are safe to call from other threads and concurrently. Concurrent sends do not have a defined relative order.
- The stages returned by `sendMessageAsync` and `close` usually complete on the event loop. Use the `*Async` methods of
  the stage, e.g. `thenRunAsync`, for continuations that block.
- The stages returned by `publish`, `subscribe` and `unsubscribe` complete on whichever thread completes the broker
  operation, which can be an event loop, a thread of the broker, the calling thread for an operation that needs no
  broker call, or the timeout thread of `CompletableFuture` after the broker operation timeout.
  Calling `stop()` from such a continuation fails on an event loop, so use `thenRunAsync` for it as well.
- The message decoder runs on the event loop, and so does the encoder for `sendMessage` and `sendMessageAsync`, also
  with a `callbackExecutor`, so large messages with an expensive codec delay the other sessions of that loop.
  `broadcast` encodes on its calling thread and a topic message is encoded on the thread the broker delivers it on,
  so the encoder must support concurrent calls.
- The application owns the configured executor and is responsible for shutting it down.
