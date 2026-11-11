# JSON and pub/sub

For JSON support, add the Jackson extension:

```xml
<dependency>
    <groupId>pl.mbaracz</groupId>
    <artifactId>pongwire-jackson</artifactId>
    <version>1.0-SNAPSHOT</version>
</dependency>
```

The example in [Authentication and session context](handshake.md) configures the Jackson codec and publishes to a topic.

The JSON decoder accepts a single UTF-8 encoded value and rejects `null`, trailing content and other encodings. Without
a mapper, the codecs use Jackson's defaults with java.time support. A mapper passed to the decoder handles input from
clients, so it must not enable polymorphic typing, e.g. `activateDefaultTyping`, which lets a client choose the classes
the server instantiates.

The stages returned by `publish`, `subscribe`, `unsubscribe` and `unsubscribeAllTopics` are where the failures of
these broker operations are reported, so handle them. The unsubscribe the server runs itself when the last subscriber
of a topic disconnects logs its failure at WARN. A published message is encoded when the broker delivers it, which may
be after the stage completes, so do not change it until every delivery is done.
A broker operation that does not complete within `brokerOperationTimeout` (30 seconds by default) fails its stage.
