package pl.mbaracz.pongwire;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.CodecException;
import io.netty.handler.codec.DecoderException;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequestEncoder;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseDecoder;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.ContinuationWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocket13FrameEncoder;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageDecoder;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageEncoder;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.Inflater;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

class CompressionTest {

    // Marks a compressed message (RFC 7692, section 6)
    private static final int RSV1 = 0b100;

    // Empty block that ends a compressed message, the sender removes it (RFC 7692, section 7.2.1)
    private static final byte[] MESSAGE_TAIL = {0x00, 0x00, (byte) 0xff, (byte) 0xff};

    private WebSocketServer<String, Object> server;

    @BeforeEach
    void setUp() {
        server = new WebSocketServer<String, Object>()
            .configure(configurer -> configurer
                .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
                .setMessageEncoder(PlainTextMessageEncoder.INSTANCE)
                .setCompressionEnabled(true)
            );
    }

    /**
     * Sends the handshake request with the extension offer and decodes the response the way a client does.
     */
    private static HttpResponse handshake(EmbeddedChannel channel, String extensionOffer) {
        FullHttpRequest request = Util.createHttpRequest("/");
        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS, extensionOffer);
        channel.writeInbound(request);

        EmbeddedChannel client = Util.newEmbeddedChannel(new HttpResponseDecoder());
        ByteBuf buffer;

        while ((buffer = channel.readOutbound()) != null) {
            client.writeInbound(buffer);
        }

        return client.readInbound();
    }

    /**
     * Creates a channel with the server's pipeline and completes a handshake that negotiates compression.
     */
    private static EmbeddedChannel connectWithCompression(WebSocketServer<String, Object> server) {
        return connectWithExtensions(server, "permessage-deflate");
    }

    /**
     * Offers permessage-deflate and checks the extensions the server answered with.
     */
    private static EmbeddedChannel connectWithExtensions(WebSocketServer<String, Object> server, String expectedExtensions) {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        HttpResponse response = handshake(channel, "permessage-deflate");

        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS))
            .as("Should negotiate compression")
            .isEqualTo(expectedExtensions);
        return channel;
    }

    /**
     * Compresses the text the way a client compresses a message (RFC 7692, section 7.2.1).
     */
    private static ByteBuf compress(String text) {
        Deflater deflater = new Deflater(Deflater.DEFAULT_COMPRESSION, true);
        deflater.setInput(text.getBytes(StandardCharsets.UTF_8));

        byte[] buffer = new byte[1024];
        int length = deflater.deflate(buffer, 0, buffer.length, Deflater.SYNC_FLUSH);
        deflater.end();

        // The sync flush ends the data with the empty block, which is not sent
        return Unpooled.wrappedBuffer(buffer, 0, length - MESSAGE_TAIL.length);
    }

    /**
     * Decompresses a message the way a client does (RFC 7692, section 7.2.2).
     */
    private static String decompress(ByteBuf content) throws DataFormatException {
        byte[] compressed = ByteBufUtil.getBytes(content);

        // Restore the empty block the sender removed
        byte[] input = Arrays.copyOf(compressed, compressed.length + MESSAGE_TAIL.length);
        System.arraycopy(MESSAGE_TAIL, 0, input, compressed.length, MESSAGE_TAIL.length);

        Inflater inflater = new Inflater(true);
        inflater.setInput(input);

        byte[] buffer = new byte[1024];
        int length = inflater.inflate(buffer);
        inflater.end();

        return new String(buffer, 0, length, StandardCharsets.UTF_8);
    }

    @Test
    void shouldNotNegotiateCompressionWhenItIsNotEnabled() {
        server.configure(configurer -> configurer.setCompressionEnabled(false));

        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        HttpResponse response = handshake(channel, "permessage-deflate; client_max_window_bits");

        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS)).as("Should not negotiate any extension").isNull();
    }

    @Test
    void shouldNegotiatePermessageDeflateWhenClientOffersIt() {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        HttpResponse response = handshake(channel, "permessage-deflate; client_max_window_bits");

        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS))
            .as("Should negotiate permessage-deflate")
            .isEqualTo("permessage-deflate");
    }

    @Test
    void shouldAcceptServerNoContextTakeoverWhenClientRequestsIt() {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        HttpResponse response = handshake(channel, "permessage-deflate; server_no_context_takeover");

        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS))
            .as("Should accept server_no_context_takeover")
            .isEqualTo("permessage-deflate;server_no_context_takeover");
    }

    @Test
    void shouldResetServerContextWhenItIsConfiguredAlthoughClientDidNotAsk() {
        server.configure(configurer -> configurer.setServerNoContextTakeover(true));

        connectWithExtensions(server, "permessage-deflate;server_no_context_takeover");
    }

    @Test
    void shouldSendFramesBelowThresholdUncompressed() throws DataFormatException {
        List<WebSocketSession<String, Object>> opened = new ArrayList<>();
        server
            .configure(configurer -> configurer.setCompressionThreshold(10))
            .onOpen(opened::add);
        EmbeddedChannel channel = connectWithCompression(server);

        opened.getFirst().sendMessage("short");
        WebSocketFrame small = assertThat(Util.readFromServer(channel)).asInstanceOf(type(TextWebSocketFrame.class)).actual();
        assertThat(small.rsv()).as("Small frame should not be compressed").isZero();
        small.release();

        opened.getFirst().sendMessage("long enough to compress");
        WebSocketFrame large = assertThat(Util.readFromServer(channel)).asInstanceOf(type(TextWebSocketFrame.class)).actual();
        assertThat(large.rsv()).as("Large frame should be compressed").isEqualTo(RSV1);
        assertThat(decompress(large.content())).as("Decompressed message").isEqualTo("long enough to compress");
        large.release();
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 10})
    void shouldRejectCompressionLevelOutsideZlibRange(int level) {
        assertThatThrownBy(() -> server.configure(configurer -> configurer.setCompressionLevel(level)))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldAcceptOfferWhenClientRequestsFullServerWindow() {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        HttpResponse response = handshake(channel, "permessage-deflate; server_max_window_bits=15");

        // The accepted parameter is answered with its value (RFC 7692, section 7.1.2.1)
        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS))
            .as("Should accept the offer")
            .startsWith("permessage-deflate")
            .contains("server_max_window_bits=15");
    }

    @Test
    void shouldDeclineMalformedOfferAndUpgradeWithoutCompression() {
        List<WebSocketSession<String, Object>> opened = new ArrayList<>();
        server.onOpen(opened::add);
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        HttpResponse response = handshake(channel, "permessage-deflate; client_max_window_bits=abc");

        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS)).as("Should decline the offer").isNull();
        assertThat(opened).as("Session should be opened").hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {";", "permessage-deflate;", "permessage-deflate; =15", "permessage-deflate; client_max_window_bits=",
        "permessage-deflate; client_max_window_bits=\"15", "permessage-deflate; client_max_window_bits=1\"5",
        // Names and values that are no tokens, which Netty would skip and negotiate the next offer
        "=15, permessage-deflate", "\"permessage-deflate\"", "permessage deflate, permessage-deflate",
        "permessage-deflate; client max_window_bits", "permessage-deflate; \"client_max_window_bits\"=15",
        "permessage-deflate; client_max_window_bits=1 5", "permessage-deflate; client_max_window_bits= ",
        "permessage-deflate; client_max_window_bits=\"1,5\"", "permessage-deflate; client_max_window_bits=\"1;5\"",
        "permessage-deflate; client_max_window_bits=\"\"", "permessage-deflate; client_max_window_bits=\"1\\\"",
        "permessage-deflate; client_max_window_bits=\"1\\\\5\"", "permessage-deflate; client_max_window_bits=\"1\\ 5\"",
        // Malformed after a parameter that alone would only decline the offer
        "permessage-deflate; client_max_window_bits=+15;, permessage-deflate",
        "permessage-deflate; server_no_context_takeover=x; =1, permessage-deflate",
        "permessage-deflate; a=1; a=2; b=\"3, permessage-deflate"})
    void shouldRejectHandshakeWhenExtensionHeaderIsMalformed(String header) {
        List<Throwable> failures = new ArrayList<>();
        List<Integer> rejections = new ArrayList<>();
        server.onError((_, failure) -> failures.add(failure)).observer(new WebSocketServerObserver<>() {
            @Override
            public void handshakeRejected(int status) {
                rejections.add(status);
            }
        });
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        // Netty would split the first header into no parts at all and fail on the missing name
        HttpResponse response = handshake(channel, header);

        assertThat(response.status()).as("Should reject the handshake").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(rejections).as("Observer should see the rejection").containsExactly(400);
        assertThat(failures).as("No failure should be reported").isEmpty();
        assertThat(channel.isOpen()).as("Connection should be closed").isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "permessage-deflate; client_max_window_bits=15; client_max_window_bits=15",
        "permessage-deflate; client_max_window_bits=8; CLIENT_MAX_WINDOW_BITS=15",
        "permessage-deflate; server_no_context_takeover=garbage",
        "permessage-deflate; SERVER_NO_CONTEXT_TAKEOVER=garbage",
        "permessage-deflate; client_max_window_bits=+15",
        "permessage-deflate; CLIENT_MAX_WINDOW_BITS=+15"
    })
    void shouldDeclineOfferNettyWouldAcceptDespiteInvalidParameters(String offer) {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        HttpResponse response = handshake(channel, offer);

        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS)).as("Should decline the offer").isNull();
    }

    @Test
    void shouldNegotiateWellFormedOfferListedAfterMalformedOne() {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        HttpResponse response = handshake(channel, "permessage-deflate; client_max_window_bits=+15, , permessage-deflate; client_max_window_bits=\"15\"");

        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS))
            .as("Should negotiate the well-formed offer")
            .isEqualTo("permessage-deflate");
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "permessage-deflate; client_max_window_bits=\"1\\5\"",
        "permessage-deflate ;\tclient_max_window_bits=\"15\"\t; server_no_context_takeover",
        "permessage-deflate; client_max_window_bits = 15", "permessage-deflate; client_max_window_bits\t=\t\"15\"",
        "x-unknown; flag; value=a.b!c, permessage-deflate; client_max_window_bits"
    })
    void shouldNegotiateOfferWithQuotedAndEscapedTokens(String offer) {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        HttpResponse response = handshake(channel, offer);

        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS)).as("Should negotiate compression").startsWith("permessage-deflate");
    }

    @ParameterizedTest
    @ValueSource(strings = {"permessage-deflate; a=\"%s\"", "permessage-deflate; a=%s", "%s; a", "permessage-deflate; %s"})
    void shouldUpgradeWhenOfferHasLongToken(String offer) {
        List<Throwable> failures = new ArrayList<>();
        server.onError((_, failure) -> failures.add(failure));
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        // Close to the limit of the request headers, 8 KiB by default
        HttpResponse response = handshake(channel, offer.formatted("x".repeat(7000)));

        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(failures).as("No failure should be reported").isEmpty();
    }

    @Test
    void shouldNegotiateOfferFromLaterExtensionsHeader() {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        FullHttpRequest request = Util.createHttpRequest("/");
        request.headers()
            .add(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS, "x-webkit-deflate-frame")
            .add(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS, "permessage-deflate");
        channel.writeInbound(request);

        EmbeddedChannel client = Util.newEmbeddedChannel(new HttpResponseDecoder());
        ByteBuf buffer;
        while ((buffer = channel.readOutbound()) != null) {
            client.writeInbound(buffer);
        }
        HttpResponse response = client.readInbound();

        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS)).as("Should negotiate compression").isEqualTo("permessage-deflate");
    }

    @Test
    void shouldCloseConnectionWithProtocolErrorWhenContinuationFrameHasRsv1() {
        List<String> received = new ArrayList<>();
        server.onMessage((_, message) -> received.add(message));
        EmbeddedChannel channel = connectWithCompression(server);
        ByteBuf compressed = compress("Hello, compressed world");
        int half = compressed.readableBytes() / 2;

        Util.sendFromClient(
            channel,
            new TextWebSocketFrame(false, RSV1, compressed.retainedSlice(0, half)),
            new ContinuationWebSocketFrame(true, RSV1, compressed.retainedSlice(half, compressed.readableBytes() - half))
        );
        compressed.release();

        CloseWebSocketFrame closeFrame = assertThat(Util.readFromServer(channel))
            .as("Should send a close frame")
            .asInstanceOf(type(CloseWebSocketFrame.class))
            .actual();
        assertThat(closeFrame.statusCode()).as("Close status").isEqualTo(WebSocketCloseStatus.PROTOCOL_ERROR.code());
        closeFrame.release();
        assertThat(received).as("Message should not be handled").isEmpty();
    }

    @Test
    void shouldCloseAfterCloseTimeoutWhenClientDoesNotReadValidatorCloseFrame() {
        EmbeddedChannel channel = connectWithCompression(server);
        channel.freezeTime();

        // The validator's close frame waits behind a client that does not read
        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void flush(ChannelHandlerContext context) {
            }
        });
        sendContinuationWithRsv1(channel);

        assertThat(channel.isOpen()).as("Should wait for the close frame to be written").isTrue();

        channel.advanceTimeBy(5, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();

        assertThat(channel.isOpen()).as("Should close after the close timeout").isFalse();
    }

    @Test
    void shouldSendOneCloseFrameWhenSeveralFramesHaveInvalidReservedBits() {
        EmbeddedChannel channel = connectWithCompression(server);
        List<CloseWebSocketFrame> closeFrames = new ArrayList<>();

        // Hold the flush, so the connection stays open for the second frame
        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void flush(ChannelHandlerContext context) {
            }
        });
        recordCloseFrames(channel, closeFrames);
        // The reserved bits validator behind the compression decoder would fail the connection a second time
        sendContinuationWithRsv1(channel, new TextWebSocketFrame(true, 0b010, Unpooled.EMPTY_BUFFER));

        assertThat(closeFrames).as("Should fail the connection once").hasSize(1);
    }

    @Test
    void shouldSendOneCloseFrameWhenContinuationWithRsv1FollowsFrameWithInvalidReservedBits() {
        EmbeddedChannel channel = connectWithCompression(server);
        List<CloseWebSocketFrame> closeFrames = new ArrayList<>();

        // Hold the flush, so the connection stays open for the second frame
        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void flush(ChannelHandlerContext context) {
            }
        });
        recordCloseFrames(channel, closeFrames);
        // The continuation validator before the compression decoder would fail the connection a second time
        Util.sendFromClient(
            channel,
            new TextWebSocketFrame(false, 0b010, Unpooled.copiedBuffer("Hello", StandardCharsets.UTF_8)),
            new ContinuationWebSocketFrame(true, RSV1, Unpooled.copiedBuffer("world", StandardCharsets.UTF_8))
        );

        assertThat(closeFrames).as("Should fail the connection once").hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldDecompressMessageSentInSameReadAsUpgradeRequestWhenResponseIsWrittenLater(boolean fragmented) {
        List<String> received = new ArrayList<>();
        server.onMessage((_, message) -> received.add(message));
        FullHttpRequest request = Util.createHttpRequest("/");
        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS, "permessage-deflate");
        ByteBuf compressed = compress("Hello, compressed world");
        int half = compressed.readableBytes() / 2;
        WebSocketFrame[] frames = fragmented
            ? new WebSocketFrame[]{
                new TextWebSocketFrame(false, RSV1, compressed.retainedSlice(0, half)),
                new ContinuationWebSocketFrame(true, 0, compressed.retainedSlice(half, compressed.readableBytes() - half))
            }
            : new WebSocketFrame[]{new TextWebSocketFrame(true, RSV1, compressed.retainedSlice())};
        compressed.release();
        EmbeddedChannel requestEncoder = Util.newEmbeddedChannel(new HttpRequestEncoder());
        requestEncoder.writeOutbound(request);
        EmbeddedChannel frameEncoder = Util.newEmbeddedChannel(new WebSocket13FrameEncoder(true));
        frameEncoder.writeOutbound((Object[]) frames);
        CompositeByteBuf read = Unpooled.compositeBuffer();
        ByteBuf buffer;

        while ((buffer = requestEncoder.readOutbound()) != null) {
            read.addComponent(true, buffer);
        }
        while ((buffer = frameEncoder.readOutbound()) != null) {
            read.addComponent(true, buffer);
        }

        // The compression decoder is installed only once the 101 response is written
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        AtomicBoolean holding = new AtomicBoolean(true);
        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void flush(ChannelHandlerContext context) {
                if (!holding.get()) {
                    context.flush();
                }
            }
        });
        channel.writeInbound(read);
        assertThat(received).as("Message should wait for the session").isEmpty();

        holding.set(false);
        channel.flush();
        channel.releaseOutbound();

        assertThat(received).as("Message should be decompressed").containsExactly("Hello, compressed world");
        assertThat(channel.isOpen()).as("Connection should stay open").isTrue();
    }

    private static void recordCloseFrames(EmbeddedChannel channel, List<CloseWebSocketFrame> closeFrames) {
        channel.pipeline().addAfter("outboundCloseInfo", "closeFrames", new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
                if (message instanceof CloseWebSocketFrame closeFrame) {
                    closeFrames.add(closeFrame);
                }
                context.write(message, promise);
            }
        });
    }

    /**
     * Sends a compressed message whose continuation frame carries RSV1, followed by the given frames in the same read.
     */
    private static void sendContinuationWithRsv1(EmbeddedChannel channel, WebSocketFrame... followingFrames) {
        ByteBuf compressed = compress("Hello, compressed world");
        int half = compressed.readableBytes() / 2;
        List<WebSocketFrame> frames = new ArrayList<>(List.of(
            new TextWebSocketFrame(false, RSV1, compressed.retainedSlice(0, half)),
            new ContinuationWebSocketFrame(true, RSV1, compressed.retainedSlice(half, compressed.readableBytes() - half))
        ));
        frames.addAll(Arrays.asList(followingFrames));
        compressed.release();

        Util.sendFromClient(channel, frames.toArray(WebSocketFrame[]::new));
    }

    @Test
    void shouldCloseConnectionWithProtocolErrorWhenDecompressionFailsWithCodecException() {
        EmbeddedChannel channel = connectWithCompression(server);

        // The deflate decoder fails like this when the first frame of a message inflates to nothing
        channel.pipeline().fireExceptionCaught(new DecoderException(new CodecException("cannot read uncompressed buffer")));

        CloseWebSocketFrame closeFrame = assertThat(Util.readFromServer(channel))
            .as("Should send a close frame")
            .asInstanceOf(type(CloseWebSocketFrame.class))
            .actual();
        assertThat(closeFrame.statusCode()).as("Close status").isEqualTo(WebSocketCloseStatus.PROTOCOL_ERROR.code());
        closeFrame.release();
        assertThat(channel.isOpen()).as("Channel should be closed").isFalse();
    }

    @Test
    void shouldDeclineOfferWhenClientRequestsServerWindowBelowFullSize() {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        HttpResponse response = handshake(channel, "permessage-deflate; server_max_window_bits=10");

        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS)).as("Should decline the offer").isNull();
    }

    @Test
    void shouldPassDecompressedMessageToHandlerWhenCompressedMessageIsReceived() {
        List<String> received = new ArrayList<>();
        server.onMessage((_, message) -> received.add(message));

        EmbeddedChannel channel = connectWithCompression(server);

        Util.sendFromClient(channel, new TextWebSocketFrame(true, RSV1, compress("Hello")));

        assertThat(received).as("Should receive the decompressed message").isEqualTo(List.of("Hello"));
    }

    @Test
    void shouldCompressSentMessageWhenCompressionIsNegotiated() throws DataFormatException {
        List<WebSocketSession<String, Object>> opened = new ArrayList<>();
        server.onOpen(opened::add);

        EmbeddedChannel channel = connectWithCompression(server);

        opened.getFirst().sendMessage("Hello");

        WebSocketFrame frame = assertThat(Util.readFromServer(channel)).asInstanceOf(type(TextWebSocketFrame.class)).actual();
        assertThat(frame.rsv()).as("Should mark the message as compressed").isEqualTo(RSV1);
        assertThat(decompress(frame.content())).as("Should send the compressed message").isEqualTo("Hello");
        frame.release();
    }

    @Test
    void shouldCloseConnectionWith1009WhenCompressedMessageExpandsPastMaxMessageSize() {
        List<String> received = new ArrayList<>();
        server
            .configure(configurer -> configurer
                .setMaxFrameSize(1024)
                .setMaxMessageSize(1024)
            )
            .onMessage((_, message) -> received.add(message));

        EmbeddedChannel channel = connectWithCompression(server);

        // Send a message that compresses to a few bytes, but inflates to ten times the limit
        Util.sendFromClient(channel, new TextWebSocketFrame(true, RSV1, compress("a".repeat(10 * 1024))));

        CloseWebSocketFrame closeFrame = assertThat(Util.readFromServer(channel)).asInstanceOf(type(CloseWebSocketFrame.class)).actual();
        assertThat(closeFrame.statusCode()).as("Should send message too big status").isEqualTo(WebSocketCloseStatus.MESSAGE_TOO_BIG.code());
        assertThat(channel.isOpen()).as("Channel should be closed").isFalse();
        assertThat(received).as("Message should not be delivered").isEmpty();
        closeFrame.release();
    }

    @Test
    void shouldReportSessionClosedOnceWhenCompressedMessageIsCorrupted() {
        List<String> events = new ArrayList<>();
        server
            .onError((_, failure) -> events.add("error " + failure.getClass().getSimpleName()))
            .onClose((_, _, code) -> events.add("close " + code));
        EmbeddedChannel channel = connectWithCompression(server);

        // Netty's decompressor fails once more when it is cleaned up at the close of the connection
        Util.sendFromClient(channel, new TextWebSocketFrame(true, RSV1, Unpooled.wrappedBuffer(new byte[]{1, 2, 3, 4, 5, 6, 7, 8})));
        channel.releaseOutbound();

        assertThat(channel.isOpen()).as("Connection should be closed").isFalse();
        assertThat(events).as("Callbacks").containsExactly("error DecompressionException", "close 1007");
        assertThat(server.getSessionCount()).as("Session should be removed").isZero();
    }

    @Test
    void shouldCloseConnectionWith1007WhenCompressedMessageIsCorrupted() {
        List<String> received = new ArrayList<>();
        server.onMessage((_, message) -> received.add(message));

        EmbeddedChannel channel = connectWithCompression(server);

        // 0xff starts a DEFLATE block of the reserved type 11, which cannot be inflated
        Util.sendFromClient(channel, new TextWebSocketFrame(true, RSV1, Unpooled.wrappedBuffer(new byte[]{(byte) 0xff, (byte) 0xff})));

        CloseWebSocketFrame closeFrame = assertThat(Util.readFromServer(channel)).asInstanceOf(type(CloseWebSocketFrame.class)).actual();
        assertThat(closeFrame.statusCode()).as("Should send invalid payload data status").isEqualTo(WebSocketCloseStatus.INVALID_PAYLOAD_DATA.code());
        assertThat(channel.isOpen()).as("Channel should be closed").isFalse();
        assertThat(received).as("Message should not be delivered").isEmpty();
        closeFrame.release();
    }

    // RSV1, RSV2 and RSV3, the decoder lets them through once compression is enabled
    @ParameterizedTest
    @ValueSource(ints = {0b100, 0b010, 0b001})
    void shouldCloseConnectionWithProtocolErrorWhenFrameHasReservedBitSetWithoutNegotiatedCompression(int rsv) {
        List<String> received = new ArrayList<>();
        server.onMessage((_, message) -> received.add(message));

        // Connect without offering compression
        EmbeddedChannel channel = Util.connect(server);

        Util.sendFromClient(channel, new TextWebSocketFrame(true, rsv, Unpooled.copiedBuffer("Hello", StandardCharsets.UTF_8)));

        // Assert connection was failed with a protocol error close frame
        CloseWebSocketFrame closeFrame = assertThat(Util.readFromServer(channel)).asInstanceOf(type(CloseWebSocketFrame.class)).actual();
        assertThat(closeFrame.statusCode()).as("Should send protocol error status").isEqualTo(WebSocketCloseStatus.PROTOCOL_ERROR.code());
        assertThat(channel.isOpen()).as("Channel should be closed").isFalse();
        assertThat(received).as("Message should not be delivered").isEmpty();
        closeFrame.release();
    }
}
