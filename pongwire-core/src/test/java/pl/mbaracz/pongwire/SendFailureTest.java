package pl.mbaracz.pongwire;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundBuffer;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import pl.mbaracz.pongwire.configuration.BackpressurePolicy;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageDecoder;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageEncoder;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SendFailureTest {

    private final List<WebSocketSession<String, Object>> opened = new ArrayList<>();
    private final List<String> encoded = new ArrayList<>();
    private final List<String> reported = new ArrayList<>();
    private WebSocketServer<String, Object> server;

    @BeforeEach
    void setUp() {
        server = new WebSocketServer<String, Object>()
            .configure(configurer -> configurer
                .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
                .setMessageEncoder(message -> {
                    encoded.add(message);
                    return PlainTextMessageEncoder.INSTANCE.encode(message);
                })
                .setBackpressurePolicy(BackpressurePolicy.REJECT_NEW)
            )
            .onOpen(opened::add)
            .onError((_, exception) -> reported.add("onError " + exception.getMessage()))
            .observer(new WebSocketServerObserver<>() {
                @Override
                public void messageSent(WebSocketSession<String, Object> session) {
                    reported.add("observer sent");
                }

                @Override
                public void exception(WebSocketSession<String, Object> session, Throwable exception) {
                    reported.add("observer " + exception.getMessage());
                }
            });
    }

    @Test
    void shouldReportRefusalOnlyToCallerWhenBufferIsFull() {
        server.configure(configurer -> configurer.setCloseOnException(true));
        EmbeddedChannel channel = Util.connect(server);
        setWritable(channel, false);

        CompletableFuture<Void> send = opened.getFirst().sendMessageAsync("refused").toCompletableFuture();

        assertThatThrownBy(send::join).cause().isInstanceOf(BackpressureException.class);
        assertThat(reported).as("Error handler and observer should not be called").isEmpty();
        assertThat(Util.readFromServer(channel)).as("Session should not be closed").isNull();
        assertThat(channel.isOpen()).as("Connection should stay open").isTrue();
    }

    @Test
    void shouldRefuseMessageBecauseOfClosingWhenBufferIsFullToo() {
        EmbeddedChannel channel = Util.connect(server);
        WebSocketSession<String, Object> session = opened.getFirst();
        session.close(1000, "bye");
        setWritable(channel, false);

        CompletableFuture<Void> send = session.sendMessageAsync("refused").toCompletableFuture();

        assertThatThrownBy(send::join).cause().isInstanceOf(IllegalStateException.class);
        assertThat(reported).as("Error handler and observer should not be called").isEmpty();
    }

    @Test
    void shouldNotEncodeMessageWhenItIsRefused() {
        EmbeddedChannel channel = Util.connect(server);
        WebSocketSession<String, Object> session = opened.getFirst();

        setWritable(channel, false);
        session.sendMessageAsync("full buffer");
        setWritable(channel, true);
        session.close(1000, "bye");
        session.sendMessageAsync("closing");

        assertThat(encoded).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @Timeout(20)
    void shouldCheckBufferOnEventLoopWhenMessageIsSentFromAnotherThread(boolean writableOnEventLoop) throws Exception {
        CompletableFuture<WebSocketSession<String, Object>> sessionOpened = new CompletableFuture<>();
        CountDownLatch releaseEventLoop = new CountDownLatch(1);
        server.onOpen(sessionOpened::complete).listen(0);
        HttpClient client = HttpClient.newHttpClient();

        try {
            client.newWebSocketBuilder()
                .buildAsync(URI.create("ws://127.0.0.1:" + server.getLocalAddress().getPort()), new WebSocket.Listener() {
                })
                .get(5, TimeUnit.SECONDS);
            WebSocketSession<String, Object> session = sessionOpened.get(5, TimeUnit.SECONDS);
            Channel channel = session.getChannelContext().channel();

            // The buffer changes after the call, while the message still waits for the event loop
            channel.eventLoop().submit(() -> releaseEventLoop.await(10, TimeUnit.SECONDS));
            setWritable(channel, !writableOnEventLoop);
            CompletableFuture<Void> send = session.sendMessageAsync("message").toCompletableFuture();
            setWritable(channel, writableOnEventLoop);
            releaseEventLoop.countDown();

            if (writableOnEventLoop) {
                assertThat(send).succeedsWithin(5, TimeUnit.SECONDS);
            } else {
                assertThatThrownBy(() -> send.get(5, TimeUnit.SECONDS)).cause().isInstanceOf(BackpressureException.class);
                assertThat(encoded).as("Refused message should not be encoded").isEmpty();
            }
        } finally {
            releaseEventLoop.countDown();
            client.shutdownNow();
            server.stop();
        }
    }

    @Test
    void shouldReportFailedWriteWhenServerIsClosingSession() {
        EmbeddedChannel channel = Util.connect(server);
        holdFlushes(channel);
        CompletableFuture<Void> send = opened.getFirst().sendMessageAsync("accepted").toCompletableFuture();

        opened.getFirst().close(1000, "bye");
        failOldestWrite(channel);

        assertThatThrownBy(send::join).cause().hasMessage("write failed");
        assertThat(reported).containsExactly("onError write failed", "observer write failed");
    }

    @Test
    void shouldNotReportFailedWriteWhenClientSentCloseFrame() {
        EmbeddedChannel channel = Util.connect(server);
        holdFlushes(channel);
        CompletableFuture<Void> send = opened.getFirst().sendMessageAsync("accepted").toCompletableFuture();

        Util.sendFromClient(channel, new CloseWebSocketFrame(1000, "bye"));
        assertThat(channel.isActive()).as("Close reply is still pending").isTrue();
        failOldestWrite(channel);

        assertThatThrownBy(send::join).cause().hasMessage("write failed");
        assertThat(reported).as("Session was already reported closed").isEmpty();
    }

    @Test
    void shouldNotReportFailedWriteWhenConnectionDrops() {
        EmbeddedChannel channel = Util.connect(server);
        holdFlushes(channel);
        CompletableFuture<Void> send = opened.getFirst().sendMessageAsync("accepted").toCompletableFuture();

        channel.close();

        assertThatThrownBy(send::join).cause().isInstanceOf(ClosedChannelException.class);
        assertThat(reported).as("Error handler and observer should not be called").isEmpty();
    }

    private static void setWritable(Channel channel, boolean writable) {
        channel.unsafe().outboundBuffer().setUserDefinedWritability(1, writable);
    }

    /**
     * Holds back flushes like a client that stops reading, so written messages stay in the write buffer.
     */
    private static void holdFlushes(EmbeddedChannel channel) {
        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void flush(ChannelHandlerContext context) {
            }
        });
    }

    /**
     * Fails the first message in the write buffer without closing the connection.
     */
    private static void failOldestWrite(EmbeddedChannel channel) {
        ChannelOutboundBuffer buffer = channel.unsafe().outboundBuffer();
        buffer.addFlush();
        buffer.remove(new IllegalStateException("write failed"));
    }
}
