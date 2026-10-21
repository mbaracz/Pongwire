package pl.mbaracz.pongwire;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.compression.DecompressionException;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.ContinuationWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PongWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocket13FrameDecoder;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageDecoder;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageEncoder;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class PingPongTest {

    private WebSocketServer<String, Object> server;

    @BeforeEach
    void setUp() {
        server = new WebSocketServer<String, Object>()
            .configure(configurer -> configurer
                .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
                .setMessageEncoder(PlainTextMessageEncoder.INSTANCE)
            );
    }

    /**
     * Holds back flushes like a client that stops reading, until the gate is opened.
     */
    private static final class OutboundGate extends ChannelOutboundHandlerAdapter {

        private boolean open;

        @Override
        public void flush(ChannelHandlerContext context) {
            if (open) {
                context.flush();
            }
        }

        void open(EmbeddedChannel channel) {
            open = true;
            channel.flush();
        }
    }

    private static OutboundGate holdFlushes(EmbeddedChannel channel) {
        OutboundGate gate = new OutboundGate();
        channel.pipeline().addFirst(gate);
        return gate;
    }

    private static AtomicInteger countFlushes(EmbeddedChannel channel) {
        AtomicInteger flushes = new AtomicInteger();
        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void flush(ChannelHandlerContext context) {
                flushes.incrementAndGet();
                context.flush();
            }
        });
        return flushes;
    }

    /**
     * Decodes every frame the server has written so far.
     */
    private static List<WebSocketFrame> readAllFromServer(EmbeddedChannel channel) {
        EmbeddedChannel client = new EmbeddedChannel(new WebSocket13FrameDecoder(false, true, 65536));
        List<WebSocketFrame> frames = new ArrayList<>();
        ByteBuf buffer;
        WebSocketFrame frame;

        while ((buffer = channel.readOutbound()) != null) {
            client.writeInbound(buffer);
        }

        while ((frame = client.readInbound()) != null) {
            frames.add(frame);
        }

        client.finishAndReleaseAll();
        return frames;
    }

    @AfterEach
    void tearDown() {
        if (server.isRunning()) {
            server.stop();
        }
    }

    @Test
    void shouldRespondWithPongWhenClientSendsPing() {
        server.listen(8083);

        // Construct channel and perform handshake
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerHandler<>(server));
        Util.completeHandshake(channel, "/");

        // Construct ping frame and send it, the pong is flushed when the read completes
        String messageToSend = "heartbeat";
        ByteBuf byteBuf = Unpooled.wrappedBuffer(messageToSend.getBytes(StandardCharsets.UTF_8));
        PingWebSocketFrame pingFrame = new PingWebSocketFrame(byteBuf);
        channel.writeInbound(pingFrame);

        // Read pong frame
        PongWebSocketFrame pongFrame = channel.readOutbound();
        String outputMessage = pongFrame.content().toString(StandardCharsets.UTF_8);

        // Assert we received pong frame with the same content
        assertThat(outputMessage).as("Received text differs from the sent one").isEqualTo(messageToSend);
        pongFrame.release();
    }

    @Test
    void shouldIgnorePongWhenClientSendsIt() {
        server
            .configure(configurer -> configurer.setCloseOnException(true))
            .listen(8084);

        // Construct channel and perform handshake
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerHandler<>(server));
        Util.completeHandshake(channel, "/");

        // Construct pong frame and send
        ByteBuf byteBuf = Unpooled.wrappedBuffer("heartbeat".getBytes(StandardCharsets.UTF_8));
        channel.writeInbound(new PongWebSocketFrame(byteBuf));

        // Assert pong is accepted without a response and without closing the connection
        assertThat(channel.<Object>readOutbound()).as("Outbound should be null").isNull();
        assertThat(channel.isOpen()).as("Channel should stay open").isTrue();
    }

    @Test
    void shouldFlushPongsOnceWhenPingsArriveInOneRead() {
        EmbeddedChannel channel = Util.connect(server);
        AtomicInteger flushes = countFlushes(channel);

        Util.sendFromClient(channel, new PingWebSocketFrame(), new PingWebSocketFrame(), new PingWebSocketFrame());

        List<WebSocketFrame> frames = readAllFromServer(channel);

        assertThat(flushes.get()).as("Should flush once per read").isEqualTo(1);
        assertThat(frames).as("Should answer every Ping").hasSize(3).allMatch(PongWebSocketFrame.class::isInstance);
        frames.forEach(WebSocketFrame::release);
    }

    @Test
    void shouldNotAnswerPingWhenCloseFrameWasSentInSameRead() {
        // Autobahn 3.2: with compression enabled, the reserved bits validator closes the connection
        server.configure(configurer -> configurer.setCompressionEnabled(true));
        EmbeddedChannel channel = Util.connect(server);

        // A socket writes both frames at once, while this channel would fail the Pong once the close frame closed it
        List<ByteBuf> written = new ArrayList<>();
        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
                written.add(((ByteBuf) message).retainedDuplicate());
                context.write(message, promise);
            }
        });

        Util.sendFromClient(
            channel,
            new TextWebSocketFrame(true, 0b010, Unpooled.copiedBuffer("Hello", StandardCharsets.UTF_8)),
            new PingWebSocketFrame()
        );

        assertThat(written).as("Only the close frame should be written").hasSize(1);
        EmbeddedChannel client = new EmbeddedChannel(new WebSocket13FrameDecoder(false, true, 65536));
        client.writeInbound(written.getFirst());
        assertThat(client.<Object>readInbound()).as("Written frame").isInstanceOf(CloseWebSocketFrame.class).satisfies(ReferenceCountUtil::release);
        client.finishAndReleaseAll();
    }

    @Test
    void shouldAnswerPingWhileWaitingForClientCloseFrame() {
        List<WebSocketSession<String, Object>> sessions = new ArrayList<>();
        server.onOpen(sessions::add);
        EmbeddedChannel channel = Util.connect(server);
        List<WebSocketFrame> written = recordWrittenFrames(channel);
        sessions.getFirst().close(WebSocketCloseStatus.NORMAL_CLOSURE.code(), "bye");

        Util.sendFromClient(channel, new PingWebSocketFrame(Unpooled.copiedBuffer("ping", StandardCharsets.UTF_8)));

        assertThat(written).as("Should write the close frame and the Pong").hasSize(2);
        assertThat(written.get(1)).as("Should answer the Ping until the client's close frame arrives").isInstanceOf(PongWebSocketFrame.class);
        written.forEach(WebSocketFrame::release);
    }

    @Test
    void shouldAnswerDeferredPingWhenGracefulCloseStartedMeanwhile() {
        List<WebSocketSession<String, Object>> sessions = new ArrayList<>();
        server.configure(configurer -> configurer.setWriteBufferWaterMark(1024, 2048)).onOpen(sessions::add);
        EmbeddedChannel channel = Util.connect(server);
        List<WebSocketFrame> written = recordWrittenFrames(channel);
        OutboundGate gate = holdFlushes(channel);
        channel.writeAndFlush(new TextWebSocketFrame("x".repeat(4096)));

        Util.sendFromClient(channel, new PingWebSocketFrame(Unpooled.copiedBuffer("ping", StandardCharsets.UTF_8)));
        sessions.getFirst().close(WebSocketCloseStatus.NORMAL_CLOSURE.code(), "bye");
        gate.open(channel);

        assertThat(written).as("Should write the text, the close frame and the Pong").hasSize(3);
        assertThat(written.get(2)).as("Should answer the deferred Ping").isInstanceOf(PongWebSocketFrame.class);
        written.forEach(WebSocketFrame::release);
    }

    @Test
    void shouldNotAnswerPingWhenValidatorFailsConnectionDuringGracefulClose() {
        List<WebSocketSession<String, Object>> sessions = new ArrayList<>();
        server.onOpen(sessions::add);
        EmbeddedChannel channel = Util.connect(server);
        List<WebSocketFrame> written = recordWrittenFrames(channel);
        sessions.getFirst().close(WebSocketCloseStatus.NORMAL_CLOSURE.code(), "bye");

        // The validator's close frame waits for the flush at the end of the read that also carries the Ping
        Util.sendFromClient(
            channel,
            new TextWebSocketFrame(Unpooled.wrappedBuffer(new byte[]{(byte) 0xff})),
            new PingWebSocketFrame(Unpooled.copiedBuffer("ping", StandardCharsets.UTF_8))
        );

        assertThat(written).as("Should write nothing after the close frames").isNotEmpty().allMatch(CloseWebSocketFrame.class::isInstance);
        written.forEach(WebSocketFrame::release);
    }

    @Test
    void shouldNotAnswerPingWhenOversizedMessageFailsConnectionDuringGracefulClose() {
        List<WebSocketSession<String, Object>> sessions = new ArrayList<>();
        server.configure(configurer -> configurer.setMaxFrameSize(16).setMaxMessageSize(16)).onOpen(sessions::add);
        EmbeddedChannel channel = Util.connect(server);
        List<WebSocketFrame> written = recordWrittenFrames(channel);
        sessions.getFirst().close(WebSocketCloseStatus.NORMAL_CLOSURE.code(), "bye");

        // The aggregator writes its close frame without an exception, so only the written frame fails the connection
        Util.sendFromClient(
            channel,
            new TextWebSocketFrame(false, 0, Unpooled.copiedBuffer("0123456789", StandardCharsets.UTF_8)),
            new ContinuationWebSocketFrame(true, 0, Unpooled.copiedBuffer("0123456789", StandardCharsets.UTF_8)),
            new PingWebSocketFrame(Unpooled.copiedBuffer("ping", StandardCharsets.UTF_8))
        );

        assertThat(written).as("Should write nothing after the close frames").hasSize(2).allMatch(CloseWebSocketFrame.class::isInstance);
        written.forEach(WebSocketFrame::release);
    }

    @Test
    void shouldCloseConnectionWhenDecompressionFailsDuringGracefulClose() {
        List<WebSocketSession<String, Object>> sessions = new ArrayList<>();
        server.onOpen(sessions::add);
        EmbeddedChannel channel = Util.connect(server);
        List<WebSocketFrame> written = recordWrittenFrames(channel);
        sessions.getFirst().close(WebSocketCloseStatus.NORMAL_CLOSURE.code(), "bye");

        // The compression decoder reports a corrupt message without a close frame of its own
        channel.pipeline().fireExceptionCaught(new DecompressionException("corrupt"));

        assertThat(channel.isOpen()).as("Should not wait for the close frame of a client that failed the connection").isFalse();
        assertThat(written).as("Should only write the close frame of the graceful close").singleElement().isInstanceOf(CloseWebSocketFrame.class);
        written.forEach(WebSocketFrame::release);
    }

    @Test
    void shouldDropDeferredPongWhenConnectionFailsDuringGracefulClose() {
        List<WebSocketSession<String, Object>> sessions = new ArrayList<>();
        server.configure(configurer -> configurer.setWriteBufferWaterMark(1024, 2048)).onOpen(sessions::add);
        EmbeddedChannel channel = Util.connect(server);
        List<WebSocketFrame> written = recordWrittenFrames(channel);
        OutboundGate gate = holdFlushes(channel);
        channel.writeAndFlush(new TextWebSocketFrame("x".repeat(4096)));

        Util.sendFromClient(channel, new PingWebSocketFrame(Unpooled.copiedBuffer("ping", StandardCharsets.UTF_8)));
        sessions.getFirst().close(WebSocketCloseStatus.NORMAL_CLOSURE.code(), "bye");
        Util.sendFromClient(channel, new TextWebSocketFrame(Unpooled.wrappedBuffer(new byte[]{(byte) 0xff})));
        gate.open(channel);

        assertThat(written).as("Should not answer the deferred Ping of a failed connection").noneMatch(PongWebSocketFrame.class::isInstance);
        written.forEach(WebSocketFrame::release);
    }

    @Test
    void shouldNotAnswerPingAfterClientCloseFrame() {
        EmbeddedChannel channel = Util.connect(server);
        List<WebSocketFrame> written = recordWrittenFrames(channel);

        Util.sendFromClient(channel, new CloseWebSocketFrame(WebSocketCloseStatus.NORMAL_CLOSURE), new PingWebSocketFrame());

        assertThat(written).as("Should only echo the close frame").hasSize(1);
        assertThat(written.getFirst()).isInstanceOf(CloseWebSocketFrame.class);
        written.forEach(WebSocketFrame::release);
    }

    /**
     * Records the frames the server writes, also those after a close frame, which a client's decoder would skip.
     */
    private static List<WebSocketFrame> recordWrittenFrames(EmbeddedChannel channel) {
        List<WebSocketFrame> frames = new ArrayList<>();

        channel.pipeline().addAfter("outboundCloseInfo", "writtenFrames", new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
                if (message instanceof WebSocketFrame frame) {
                    frames.add(frame.retainedDuplicate());
                }
                context.write(message, promise);
            }
        });
        return frames;
    }

    @Test
    void shouldStartUnwritableTimeoutAgainWhenDeferredPongFillsDrainedBuffer() {
        // Every pending byte makes the channel unwritable, so the deferred Pong makes it unwritable again
        server.configure(configurer -> configurer
            .setWriteBufferWaterMark(1, 1)
            .setUnwritableTimeout(Duration.ofSeconds(10))
        );
        EmbeddedChannel channel = Util.connect(server);
        channel.freezeTime();
        AtomicBoolean drainAllowed = new AtomicBoolean();
        AtomicBoolean drained = new AtomicBoolean();

        // Lets exactly one flush through, the Pong written during it stays in the buffer
        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void flush(ChannelHandlerContext context) {
                if (drainAllowed.get() && drained.compareAndSet(false, true)) {
                    context.flush();
                }
            }
        });
        channel.writeAndFlush(new TextWebSocketFrame("x".repeat(4096)));
        Util.sendFromClient(channel, new PingWebSocketFrame(Unpooled.copiedBuffer("ping", StandardCharsets.UTF_8)));

        // The buffer drains a second before the deadline and the Pong fills it again
        channel.advanceTimeBy(9, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        drainAllowed.set(true);
        channel.flush();
        channel.advanceTimeBy(1, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();

        assertThat(channel.isOpen()).as("The recovery should cancel the old deadline before the Pong").isTrue();

        channel.advanceTimeBy(9, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();

        assertThat(channel.isOpen()).as("The Pong left unread should close the connection after a full timeout").isFalse();
        channel.releaseOutbound();
    }

    @Test
    void shouldNotQueuePongsWhenChannelIsUnwritable() {
        server.configure(configurer -> configurer.setWriteBufferWaterMark(1024, 2048));
        EmbeddedChannel channel = Util.connect(server);
        holdFlushes(channel);
        channel.writeAndFlush(new TextWebSocketFrame("x".repeat(4096)));
        long bufferedBytes = channel.unsafe().outboundBuffer().totalPendingWriteBytes();

        for (int i = 0; i < 100; i++) {
            Util.sendFromClient(channel, new PingWebSocketFrame(Unpooled.copiedBuffer("ping " + i, StandardCharsets.UTF_8)));
        }

        assertThat(channel.unsafe().outboundBuffer().totalPendingWriteBytes())
            .as("Pongs should not grow the write buffer")
            .isEqualTo(bufferedBytes);
    }

    @Test
    void shouldAnswerMostRecentPingWhenChannelBecomesWritableAgain() {
        server.configure(configurer -> configurer.setWriteBufferWaterMark(1024, 2048));
        EmbeddedChannel channel = Util.connect(server);
        OutboundGate gate = holdFlushes(channel);
        channel.writeAndFlush(new TextWebSocketFrame("x".repeat(4096)));

        Util.sendFromClient(channel, new PingWebSocketFrame(Unpooled.copiedBuffer("first", StandardCharsets.UTF_8)));
        Util.sendFromClient(channel, new PingWebSocketFrame(Unpooled.copiedBuffer("latest", StandardCharsets.UTF_8)));
        gate.open(channel);

        List<WebSocketFrame> frames = readAllFromServer(channel);

        assertThat(frames).as("Should send the text and one Pong").hasSize(2);
        assertThat(frames.get(1)).as("Should answer the most recent Ping").isInstanceOf(PongWebSocketFrame.class);
        assertThat(frames.get(1).content().toString(StandardCharsets.UTF_8)).as("Pong payload").isEqualTo("latest");
        frames.forEach(WebSocketFrame::release);
    }

    @Test
    void shouldAnswerDeferredPingBeforeWritabilityHandlerFillsBufferAgain() {
        AtomicBoolean refilled = new AtomicBoolean();
        server
            .configure(configurer -> configurer.setWriteBufferWaterMark(1024, 2048))
            .onWritabilityChanged((session, writable) -> {
                // Fills the buffer again once, like a sender resuming after backpressure
                if (writable && refilled.compareAndSet(false, true)) {
                    session.sendMessage("y".repeat(4096));
                }
            });
        EmbeddedChannel channel = Util.connect(server);
        OutboundGate gate = holdFlushes(channel);
        channel.writeAndFlush(new TextWebSocketFrame("x".repeat(4096)));

        Util.sendFromClient(channel, new PingWebSocketFrame(Unpooled.copiedBuffer("ping", StandardCharsets.UTF_8)));
        gate.open(channel);

        List<WebSocketFrame> frames = readAllFromServer(channel);

        assertThat(frames).as("Should send the text, the Pong and the refill").hasSize(3);
        assertThat(frames.get(1)).as("Pong should precede the refill").isInstanceOf(PongWebSocketFrame.class);
        frames.forEach(WebSocketFrame::release);
    }

    @Test
    void shouldSendDeferredPongOnceWhenItsWriteChangesWritability() {
        // Every pending byte makes the channel unwritable, so writing the Pong changes the writability again
        server.configure(configurer -> configurer.setWriteBufferWaterMark(1, 1));
        EmbeddedChannel channel = Util.connect(server);
        OutboundGate gate = holdFlushes(channel);
        channel.writeAndFlush(new TextWebSocketFrame("text"));

        Util.sendFromClient(channel, new PingWebSocketFrame(Unpooled.copiedBuffer("ping", StandardCharsets.UTF_8)));
        gate.open(channel);

        List<WebSocketFrame> frames = readAllFromServer(channel);

        assertThat(frames).as("Should send the text and one Pong").hasSize(2);
        assertThat(frames.get(1).content().toString(StandardCharsets.UTF_8)).as("Pong payload").isEqualTo("ping");
        frames.forEach(WebSocketFrame::release);
    }
}
