package pl.mbaracz.pongwire;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.*;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import pl.mbaracz.pongwire.handler.UpgradeResult;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageDecoder;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageEncoder;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class SessionRegistrationTest {

    private WebSocketServer<String, Object> server;

    @BeforeEach
    void setUp() {
        server = new WebSocketServer<String, Object>()
            .configure(configurer -> configurer
                .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
                .setMessageEncoder(PlainTextMessageEncoder.INSTANCE)
            );
    }

    @Test
    void shouldNotRegisterSessionBeforeHandshakeWhenConnectionIsOpened() {
        // Open connection without sending upgrade request
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        // Assert no session was registered
        assertThat(server.getSessionByChannelId(channel.id())).as("Session should not be registered").isNull();
        assertThat(server.getConnectedSessions()).as("Connected sessions should be empty").isEmpty();
    }

    /**
     * Creates a channel that records whether a session was registered when the HTTP response was written,
     * because rejected connections are closed (and unregistered) right after the response.
     */
    private EmbeddedChannel createChannel(AtomicBoolean registeredOnResponse) {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
                registeredOnResponse.set(server.getSessionByChannelId(context.channel().id()) != null);
                context.write(message, promise);
            }
        });
        return channel;
    }

    @Test
    void shouldNotRegisterSessionWhenPlainHttpRequestIsSent() {
        AtomicBoolean registeredOnResponse = new AtomicBoolean();
        EmbeddedChannel channel = createChannel(registeredOnResponse);

        // Send http request without upgrade headers
        channel.writeInbound(new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/"));

        // Assert request was rejected and no session was registered
        HttpResponse response = Util.readResponseFromServer(channel);
        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(registeredOnResponse.get()).as("Session should not be registered while request is rejected").isFalse();
        assertThat(server.getSessionByChannelId(channel.id())).as("Session should not be registered").isNull();
    }

    @Test
    void shouldNotRegisterSessionWhenUpgradeIsRejected() {
        AtomicBoolean registeredOnResponse = new AtomicBoolean();
        server.onUpgrade((_, _) -> UpgradeResult.reject());
        EmbeddedChannel channel = createChannel(registeredOnResponse);

        // Send upgrade request
        Util.performHandshake(channel, "/");

        // Assert upgrade was rejected and no session was registered
        HttpResponse response = Util.readResponseFromServer(channel);
        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(registeredOnResponse.get()).as("Session should not be registered while upgrade is rejected").isFalse();
        assertThat(server.getSessionByChannelId(channel.id())).as("Session should not be registered").isNull();
    }

    @Test
    void shouldCloseWithoutRegisteringSessionWhenHandshakeCannotComplete() {
        // The handshake fails when its response cannot be written
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
                ReferenceCountUtil.release(message);
                promise.setFailure(new IOException("connection lost"));
            }
        });
        Util.performHandshake(channel, "/");

        // Assert no session was registered
        assertThat(server.getSessionByChannelId(channel.id())).as("Session should not be registered").isNull();
        assertThat(channel.isOpen()).as("Channel should be closed").isFalse();
    }

    @Test
    void shouldRegisterSessionBeforeOpenHandlerWhenHandshakeIsCompleted() {
        AtomicBoolean registeredOnOpen = new AtomicBoolean();

        server.onOpen(session -> registeredOnOpen.set(server.getConnectedSessions().contains(session)));

        // Construct channel and perform handshake
        EmbeddedChannel channel = Util.connect(server);

        // Assert session was registered before open handler was called
        assertThat(server.getSessionByChannelId(channel.id())).as("Session should be registered").isNotNull();
        assertThat(registeredOnOpen.get()).as("Session should be registered when open handler is called").isTrue();
    }
}
