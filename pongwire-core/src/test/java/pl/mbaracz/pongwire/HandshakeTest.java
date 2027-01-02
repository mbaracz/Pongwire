package pl.mbaracz.pongwire;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.CorruptedWebSocketFrameException;
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PongWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocket13FrameDecoder;
import io.netty.handler.codec.http.websocketx.WebSocket13FrameEncoder;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.util.ReferenceCountUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import pl.mbaracz.pongwire.handler.UpgradeResult;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageDecoder;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageEncoder;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HandshakeTest {

    private final List<WebSocketSession<String, Object>> opened = new ArrayList<>();
    private WebSocketServer<String, Object> server;

    @BeforeEach
    void setUp() {
        server = new WebSocketServer<String, Object>("/chat")
            .configure(configurer -> configurer
                .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
                .setMessageEncoder(PlainTextMessageEncoder.INSTANCE)
            )
            .onOpen(opened::add);
    }

    private HttpResponse sendRequest(FullHttpRequest request) {
        return sendRequestThroughPipeline(request).response();
    }

    /**
     * Encodes a request and sends it through the complete server pipeline, including the HTTP aggregator.
     */
    private PipelineResult sendRequestThroughPipeline(FullHttpRequest request) {
        EmbeddedChannel requestEncoder = Util.newEmbeddedChannel(new HttpRequestEncoder());
        requestEncoder.writeOutbound(request);

        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        ByteBuf buffer;

        while ((buffer = requestEncoder.readOutbound()) != null) {
            // The server may close the connection before it has read the whole request
            if (channel.isOpen()) {
                channel.writeInbound(buffer);
            } else {
                buffer.release();
            }
        }

        return new PipelineResult(Util.readResponseFromServer(channel), channel.isOpen());
    }

    private FullHttpRequest createRequestWithHeader(int size) {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat");
        request.headers().set(Util.getDefaultHeaders());
        request.headers().set("X-Large", "x".repeat(size));
        return request;
    }

    /**
     * Creates a pre-RFC 6455 (Hixie-75) request, which has no Sec-WebSocket-Version header, with the given body.
     */
    private FullHttpRequest createLegacyRequest(ByteBuf content) {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat", content);
        request.headers()
            .set(HttpHeaderNames.HOST, "localhost:8080")
            .set(HttpHeaderNames.UPGRADE, "WebSocket")
            .set(HttpHeaderNames.CONNECTION, "Upgrade")
            .set(HttpHeaderNames.ORIGIN, "http://localhost:8080");
        return request;
    }

    private record PipelineResult(HttpResponse response, boolean channelOpen) {
    }

    @Test
    void shouldUpgradeConnectionWhenUpgradeHeaderHasDifferentCase() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.UPGRADE, "WebSocket");

        HttpResponse response = sendRequest(request);

        // Assert upgrade token is compared case-insensitively
        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
    }

    @Test
    void shouldUpgradeConnectionWhenHandshakeHeadersAreWithinMaximumSize() {
        server.configure(configurer -> configurer.setMaxHandshakeHeaderSize(1024));

        PipelineResult result = sendRequestThroughPipeline(createRequestWithHeader(128));

        assertThat(result.response().status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(result.channelOpen()).as("Connection should stay open").isTrue();
    }

    @Test
    void shouldRejectHandshakeWhenHeadersExceedMaximumSize() {
        server.configure(configurer -> configurer.setMaxHandshakeHeaderSize(1024));

        PipelineResult result = sendRequestThroughPipeline(createRequestWithHeader(2048));

        assertThat(result.response().status()).as("Should reject request with oversized headers").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldRespondWithBadRequestWhenUpgradeHeaderDoesNotContainWebSocket() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.UPGRADE, "h2c");

        HttpResponse response = sendRequest(request);

        // Assert request is rejected
        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
    }

    @Test
    void shouldUpgradeConnectionWhenConnectionHeaderHasMultipleTokens() {
        // Firefox sends the upgrade token together with keep-alive
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.CONNECTION, "keep-alive, Upgrade");

        HttpResponse response = sendRequest(request);

        // Assert upgrade token is found in the token list
        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
    }

    @Test
    void shouldRespondWithBadRequestWhenConnectionHeaderHasNoUpgradeToken() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.CONNECTION, "keep-alive");

        HttpResponse response = sendRequest(request);

        // Assert request is rejected before the handshake
        assertThat(response).as("Should receive a response").isNotNull();
        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
    }

    @Test
    void shouldUpgradeConnectionWhenPathHasQueryString() {
        FullHttpRequest request = Util.createHttpRequest("/chat?token=abc");

        HttpResponse response = sendRequest(request);

        // Assert endpoint is matched by path only
        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
    }

    @Test
    void shouldRespondWithBadRequestWhenPathWithQueryStringDoesNotMatch() {
        FullHttpRequest request = Util.createHttpRequest("/other?path=/chat");

        HttpResponse response = sendRequest(request);

        // Assert query string does not affect matching
        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
    }

    @Test
    void shouldRespondWithBadRequestWhenRequestUriIsMalformed() {
        FullHttpRequest request = Util.createHttpRequest("/chat?filter={name}");

        HttpResponse response = sendRequest(request);

        // Assert malformed URI is rejected instead of failing the handler
        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
    }

    @ParameterizedTest
    @ValueSource(strings = {"ws://localhost/chat", "//evil.example/chat", "*"})
    void shouldRespondWithBadRequestWhenRequestTargetIsNotInOriginForm(String target) {
        HttpResponse response = sendRequest(Util.createHttpRequest(target));

        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://localhost:8081/chat?token=1", "HTTPS://localhost:8081/chat?token=1"})
    void shouldUpgradeConnectionWhenRequestTargetIsAbsolute(String target) {
        List<UpgradeRequest> upgrades = new ArrayList<>();
        server.onUpgrade((upgradeRequest, _) -> {
            upgrades.add(upgradeRequest);
            return UpgradeResult.accept(null);
        });

        HttpResponse response = sendRequest(Util.createHttpRequest(target));

        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(upgrades).singleElement().satisfies(upgrade -> {
            assertThat(upgrade.getPath()).as("Path of the absolute target").isEqualTo("/chat");
            assertThat(upgrade.getQueryParameters()).as("Query of the absolute target").containsEntry("token", List.of("1"));
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://:8081/chat", "http://localhost:abc/chat", "http://user@localhost:8081/chat",
        "http://[1]/chat", "http://example%ZZ/chat", "http:///chat"})
    void shouldRespondWithBadRequestWhenAuthorityOfAbsoluteRequestTargetIsMalformed(String target) {
        PipelineResult result = sendRequestThroughPipeline(Util.createHttpRequest(target));

        assertThat(result.response().status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldReportHostOfAbsoluteRequestTargetInsteadOfHostHeader() {
        List<UpgradeRequest> upgrades = new ArrayList<>();
        server.onUpgrade((upgradeRequest, _) -> {
            upgrades.add(upgradeRequest);
            return UpgradeResult.accept(null);
        });
        FullHttpRequest request = Util.createHttpRequest("http://target.example:8081/chat");
        request.headers().set(HttpHeaderNames.HOST, "other.example");

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(upgrades).singleElement().satisfies(upgrade ->
            assertThat(upgrade.getHeader("Host")).as("Host the request was sent to").isEqualTo("target.example:8081"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"/chat#ignored", "/chat?token=abc#ignored", "/chat#", "http://localhost:8081/chat#ignored"})
    void shouldRespondWithBadRequestWhenRequestTargetHasFragment(String target) {
        HttpResponse response = sendRequest(Util.createHttpRequest(target));

        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://localhost:8081", "localhost:8081/chat", "local host", "",
        "[1]", "[:::]", "[1:2:3:4:5:6:7:8:9]", "[v1.x]", "example%ZZ", "example%4", "example%", "user@example.com"})
    void shouldRespondWithBadRequestWhenHostHeaderIsMalformed(String host) {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.HOST, host);

        HttpResponse response = sendRequest(request);

        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
    }

    @Test
    void shouldRespondWithBadRequestWhenHostHeaderIsRepeated() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().add(HttpHeaderNames.HOST, "other.example");

        HttpResponse response = sendRequest(request);

        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
    }

    @Test
    void shouldRespondWithBadRequestWhenHostHeaderIsRepeatedAndRequestTargetIsAbsolute() {
        // The host of an absolute target replaces the Host header, so the server has to check the header first
        FullHttpRequest request = Util.createHttpRequest("http://localhost:8081/chat");

        request.headers().add(HttpHeaderNames.HOST, "other.example");

        HttpResponse response = sendRequest(request);

        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
    }

    @Test
    void shouldRespondToFaultCheckedFirstWhenRequestHasSeveral() {
        server.configure(configurer -> configurer.setAllowedOrigins("https://chat.example").setSubprotocols("superchat"));

        FullHttpRequest request = Util.createHttpRequest("/other");

        request.headers()
            .set(HttpHeaderNames.ORIGIN, "https://evil.example")
            .set(HttpHeaderNames.SEC_WEBSOCKET_VERSION, List.of("8", "13"))
            .set(HttpHeaderNames.SEC_WEBSOCKET_KEY, "abc")
            .set(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "other");

        // Every step repairs the fault the server responded to in the step before
        assertThat(sendRequest(request.copy()).status()).as("Wrong path").isEqualTo(HttpResponseStatus.BAD_REQUEST);

        request.setUri("/chat");
        assertThat(sendRequest(request.copy()).status()).as("Forbidden origin").isEqualTo(HttpResponseStatus.FORBIDDEN);

        request.headers().set(HttpHeaderNames.ORIGIN, "https://chat.example");
        assertThat(sendRequest(request.copy()).status()).as("Repeated version").isEqualTo(HttpResponseStatus.BAD_REQUEST);

        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_VERSION, "8");
        assertThat(sendRequest(request.copy()).status()).as("Unsupported version").isEqualTo(HttpResponseStatus.UPGRADE_REQUIRED);

        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_VERSION, "13");
        assertThat(sendRequest(request.copy()).status()).as("Invalid key").isEqualTo(HttpResponseStatus.BAD_REQUEST);

        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_KEY, Util.getDefaultHeaders().get(HttpHeaderNames.SEC_WEBSOCKET_KEY));
        assertThat(sendRequest(request.copy()).status()).as("Unsupported subprotocol").isEqualTo(HttpResponseStatus.BAD_REQUEST);

        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "superchat");
        assertThat(sendRequest(request.copy()).status()).as("No fault").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
    }

    @ParameterizedTest
    @ValueSource(strings = {"[::1]:8081", "127.0.0.1", "chat.example.com:", "[::ffff:192.0.2.1]", "chat_server:8081", "ex%41mple.com"})
    void shouldUpgradeConnectionWhenHostHeaderIsAddressOrHasNoPort(String host) {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.HOST, host);

        HttpResponse response = sendRequest(request);

        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
    }

    @Test
    void shouldRespondWithBadRequestWhenRequestIsHttp10() {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_0, HttpMethod.GET, "/chat");
        request.headers().set(Util.getDefaultHeaders());

        HttpResponse response = sendRequest(request);

        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
    }

    @Test
    void shouldRespondWithBadRequestWhenHostHeaderIsMissing() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().remove(HttpHeaderNames.HOST);

        HttpResponse response = sendRequest(request);

        assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
    }

    @Test
    void shouldRespondWithUpgradeRequiredAndCloseWhenDraftVersionIsRequested() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_VERSION, "8");

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should require RFC 6455").isEqualTo(HttpResponseStatus.UPGRADE_REQUIRED);
        assertThat(result.response().headers().get(HttpHeaderNames.SEC_WEBSOCKET_VERSION)).as("Supported version").isEqualTo("13");
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldUpgradeConnectionWhenRequestLineIsLongerThanNettyDefaultButWithinMaximumSize() {
        server.configure(configurer -> configurer.setMaxHandshakeHeaderSize(16 * 1024));

        PipelineResult result = sendRequestThroughPipeline(Util.createHttpRequest("/chat?token=" + "x".repeat(8 * 1024)));

        assertThat(result.response().status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
    }

    @Test
    void shouldRejectHandshakeWhenBodyExceedsMaximumSize() {
        server.configure(configurer -> configurer.setMaxHandshakeHeaderSize(1024));
        FullHttpRequest request = new DefaultFullHttpRequest(
            HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat", Unpooled.wrappedBuffer(new byte[2048])
        );
        request.headers().set(Util.getDefaultHeaders()).setInt(HttpHeaderNames.CONTENT_LENGTH, 2048);

        List<Integer> rejections = observeRejections();

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should reject the body").isEqualTo(HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
        assertThat(rejections).as("Observer should see the rejection once").containsExactly(413);
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldReportRejectedBodyToObserverWhenClientExpectsContinue() {
        server.configure(configurer -> configurer.setMaxHandshakeHeaderSize(1024));
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat");
        request.headers().set(Util.getDefaultHeaders())
            .set(HttpHeaderNames.EXPECT, HttpHeaderValues.CONTINUE)
            .setInt(HttpHeaderNames.CONTENT_LENGTH, 2048);
        List<Integer> rejections = observeRejections();

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should reject the announced body").isEqualTo(HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
        assertThat(rejections).as("Observer should see the rejection once").containsExactly(413);
    }

    @Test
    void shouldReportUnsupportedExpectationToObserverWithItsStatus() {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat");
        request.headers().set(Util.getDefaultHeaders()).set(HttpHeaderNames.EXPECT, "unsupported");
        List<Integer> rejections = observeRejections();

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should reject the expectation").isEqualTo(HttpResponseStatus.EXPECTATION_FAILED);
        assertThat(rejections).as("Observer should see the rejection once").containsExactly(417);
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldRejectOversizedBodyWhenObserverFails() {
        server.configure(configurer -> configurer.setMaxHandshakeHeaderSize(1024)).observer(new WebSocketServerObserver<>() {
            @Override
            public void handshakeRejected(int status) {
                throw new IllegalStateException("observer failed");
            }
        });
        FullHttpRequest request = new DefaultFullHttpRequest(
            HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat", Unpooled.wrappedBuffer(new byte[2048])
        );
        request.headers().set(Util.getDefaultHeaders()).setInt(HttpHeaderNames.CONTENT_LENGTH, 2048);

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should reject the body").isEqualTo(HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
    }

    @Test
    void shouldAnnounceCloseAndEmptyBodyWhenRequestIsRejected() {
        FullHttpRequest request = Util.createHttpRequest("/other");

        assertIsLastResponseWithoutBody(sendRequestThroughPipeline(request), HttpResponseStatus.BAD_REQUEST);
    }

    @Test
    void shouldAnnounceCloseAndEmptyBodyWhenOriginIsNotAllowed() {
        server.configure(configurer -> configurer.setAllowedOrigins("https://chat.example"));
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.ORIGIN, "https://evil.example");

        assertIsLastResponseWithoutBody(sendRequestThroughPipeline(request), HttpResponseStatus.FORBIDDEN);
    }

    @Test
    void shouldAnnounceCloseAndEmptyBodyWhenUpgradeHandlerFails() {
        server.onUpgrade((_, _) -> {
            throw new IllegalStateException("handler failed");
        });

        PipelineResult result = sendRequestThroughPipeline(Util.createHttpRequest("/chat"));

        assertIsLastResponseWithoutBody(result, HttpResponseStatus.INTERNAL_SERVER_ERROR);
    }

    @Test
    void shouldNameUpgradeProtocolWhenVersionIsUnsupported() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_VERSION, "8");

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Status").isEqualTo(HttpResponseStatus.UPGRADE_REQUIRED);
        assertThat(result.response().headers().get(HttpHeaderNames.UPGRADE)).as("Protocol to upgrade to").isEqualTo("websocket");
        assertThat(result.response().headers().get(HttpHeaderNames.SEC_WEBSOCKET_VERSION)).as("Supported version").isEqualTo("13");
        assertThat(result.response().headers().containsValue(HttpHeaderNames.CONNECTION, HttpHeaderValues.UPGRADE, true))
            .as("Upgrade should be listed as a connection option").isTrue();
        assertThat(result.response().headers().containsValue(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE, true))
            .as("Should announce the close").isTrue();
        assertThat(result.response().headers().get(HttpHeaderNames.CONTENT_LENGTH)).as("Body length").isEqualTo("0");
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
    }

    @Test
    void shouldKeepHeadersOfUpgradeHandlerButAnnounceCloseAndEmptyBodyWhenUpgradeIsRejected() {
        server.onUpgrade((_, response) -> {
            response.setStatus(401)
                .setHeader("WWW-Authenticate", "Bearer")
                .setHeader("Connection", "keep-alive")
                .setHeader("Content-Length", "42");
            return UpgradeResult.reject();
        });

        PipelineResult result = sendRequestThroughPipeline(Util.createHttpRequest("/chat"));

        assertIsLastResponseWithoutBody(result, HttpResponseStatus.UNAUTHORIZED);
        assertThat(result.response().headers().get("WWW-Authenticate")).as("Header of the upgrade handler").isEqualTo("Bearer");
    }

    @ParameterizedTest
    @ValueSource(ints = {204, 304})
    void shouldLeaveOutBodyLengthWhenUpgradeIsRejectedWithStatusThatForbidsIt(int status) {
        server.onUpgrade((_, response) -> {
            response.setStatus(status);
            return UpgradeResult.reject();
        });

        PipelineResult result = sendRequestThroughPipeline(Util.createHttpRequest("/chat"));

        assertThat(result.response().status().code()).as("Status").isEqualTo(status);
        assertThat(result.response().headers().contains(HttpHeaderNames.CONTENT_LENGTH)).as("Body length").isFalse();
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
    }

    @Test
    void shouldListUpgradeAsConnectionOptionWhenUpgradeHandlerRejectsWithUpgradeHeader() {
        server.onUpgrade((_, response) -> {
            response.setStatus(426).setHeader("Upgrade", "websocket").setHeader("Connection", "Upgrade");
            return UpgradeResult.reject();
        });

        PipelineResult result = sendRequestThroughPipeline(Util.createHttpRequest("/chat"));

        assertThat(result.response().status()).as("Status").isEqualTo(HttpResponseStatus.UPGRADE_REQUIRED);
        assertThat(result.response().headers().getAll(HttpHeaderNames.CONNECTION)).as("Connection options").containsExactly("upgrade", "close");
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
    }

    @Test
    void shouldLeaveOutTransferEncodingOfUpgradeHandlerWhenUpgradeIsRejected() {
        server.onUpgrade((_, response) -> {
            response.setStatus(403).setHeader("Transfer-Encoding", "chunked");
            return UpgradeResult.reject();
        });

        PipelineResult result = sendRequestThroughPipeline(Util.createHttpRequest("/chat"));

        assertIsLastResponseWithoutBody(result, HttpResponseStatus.FORBIDDEN);
        assertThat(result.response().headers().contains(HttpHeaderNames.TRANSFER_ENCODING))
            .as("A response with a body length has no transfer encoding").isFalse();
    }

    @Test
    void shouldCloseConnectionAfterRejectingUnsupportedExpectation() {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat");
        request.headers().set(Util.getDefaultHeaders()).set(HttpHeaderNames.EXPECT, "unsupported");

        assertIsLastResponseWithoutBody(sendRequestThroughPipeline(request), HttpResponseStatus.EXPECTATION_FAILED);
    }

    @Test
    void shouldCloseConnectionAfterRejectingOversizedBody() {
        server.configure(configurer -> configurer.setMaxHandshakeHeaderSize(1024));
        FullHttpRequest request = new DefaultFullHttpRequest(
            HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat", Unpooled.wrappedBuffer(new byte[2048])
        );
        request.headers().set(Util.getDefaultHeaders()).setInt(HttpHeaderNames.CONTENT_LENGTH, 2048);

        assertIsLastResponseWithoutBody(sendRequestThroughPipeline(request), HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
    }

    @Test
    void shouldCloseConnectionAfterRejectingAnnouncedOversizedBody() {
        server.configure(configurer -> configurer.setMaxHandshakeHeaderSize(1024));
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/chat");
        request.headers().set(Util.getDefaultHeaders())
            .set(HttpHeaderNames.EXPECT, HttpHeaderValues.CONTINUE)
            .setInt(HttpHeaderNames.CONTENT_LENGTH, 2048);

        assertIsLastResponseWithoutBody(sendRequestThroughPipeline(request), HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE);
    }

    private static void assertIsLastResponseWithoutBody(PipelineResult result, HttpResponseStatus status) {
        assertThat(result.response().status()).as("Status").isEqualTo(status);
        assertThat(result.response().headers().getAll(HttpHeaderNames.CONNECTION)).as("Should announce the close").containsExactly("close");
        assertThat(result.response().headers().getAll(HttpHeaderNames.CONTENT_LENGTH)).as("Body length").containsExactly("0");
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
    }

    private List<Integer> observeRejections() {
        List<Integer> rejections = new ArrayList<>();
        server.observer(new WebSocketServerObserver<>() {
            @Override
            public void handshakeRejected(int status) {
                rejections.add(status);
            }
        });
        return rejections;
    }

    @Test
    void shouldRespondWithUpgradeRequiredAndCloseWhenHixie75ClientConnects() {
        PipelineResult result = sendRequestThroughPipeline(createLegacyRequest(Unpooled.EMPTY_BUFFER));

        assertThat(result.response().status()).as("Should require RFC 6455").isEqualTo(HttpResponseStatus.UPGRADE_REQUIRED);
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldRespondWithUpgradeRequiredAndCloseWhenHixie76ClientConnects() {
        FullHttpRequest request = createLegacyRequest(Unpooled.wrappedBuffer(new byte[8]));
        request.headers()
            .set(HttpHeaderNames.SEC_WEBSOCKET_KEY1, "1 1")
            .set(HttpHeaderNames.SEC_WEBSOCKET_KEY2, "1 1");

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should require RFC 6455").isEqualTo(HttpResponseStatus.UPGRADE_REQUIRED);
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldSelectSubprotocolWhenClientRequestsSupportedOne() {
        server.configure(configurer -> configurer.setSubprotocols("superchat"));

        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "chat, superchat");

        HttpResponse response = sendRequest(request);

        // Assert the subprotocol supported by both sides was selected
        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL))
            .as("Should select the supported subprotocol")
            .isEqualTo("superchat");
        assertThat(opened.getFirst().getSubprotocol()).as("Session should have the selected subprotocol").isEqualTo("superchat");
    }

    @ParameterizedTest
    @ValueSource(strings = {"chat", "chat, superchat2", ""})
    void shouldRespondWithBadRequestWhenNoRequestedSubprotocolIsSupported(String requested) {
        server.configure(configurer -> configurer.setSubprotocols("superchat"));

        FullHttpRequest request = Util.createHttpRequest("/chat");
        if (!requested.isEmpty()) {
            request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, requested);
        }

        HttpResponse response = sendRequest(request);

        assertThat(response.status()).as("Should reject the upgrade").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldSelectSubprotocolWhenItIsRequestedInLaterHeaderLine() {
        server.configure(configurer -> configurer.setSubprotocols("superchat"));

        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers()
            .add(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "chat")
            .add(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "superchat");

        HttpResponse response = sendRequest(request);

        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(opened.getFirst().getSubprotocol()).as("Selected subprotocol").isEqualTo("superchat");
    }

    @ParameterizedTest
    @ValueSource(strings = {"*", " * ", "chat,*", "chat, other", "", " "})
    void shouldRejectSubprotocolThatIsNotOneToken(String subprotocol) {
        // Netty splits and trims the configured values, so a padded or embedded wildcard would still match any request
        assertThatThrownBy(() -> server.configure(configurer -> configurer.setSubprotocols("chat", subprotocol)))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldSelectNoSubprotocolWhenSubprotocolsAreNotConfigured() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, "chat");

        HttpResponse response = sendRequest(request);

        // Assert the connection was upgraded without a subprotocol, as before subprotocol support
        assertThat(response.status()).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        assertThat(response.headers().get(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL)).as("Should not select a subprotocol").isNull();
        assertThat(opened.getFirst().getSubprotocol()).as("Session should have no subprotocol").isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "abc", "AAAAAAAAAAAAAAAAAAAA"})
    void shouldRespondWithBadRequestAndCloseWhenKeyIsInvalid(String key) {
        List<UpgradeRequest> upgrades = new ArrayList<>();
        server.onUpgrade((upgradeRequest, _) -> {
            upgrades.add(upgradeRequest);
            return UpgradeResult.accept(null);
        });

        // "AAAAAAAAAAAAAAAAAAAA" is valid Base64, but decodes to 15 bytes instead of 16
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_KEY, key);

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should reject the handshake").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
        assertThat(upgrades).as("Upgrade handler should not be invoked").isEmpty();
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldRespondWithBadRequestAndCloseWhenKeyIsRepeated() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().add(HttpHeaderNames.SEC_WEBSOCKET_KEY, request.headers().get(HttpHeaderNames.SEC_WEBSOCKET_KEY));

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should reject the handshake").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"13", "8"})
    void shouldRespondWithBadRequestAndCloseWhenVersionIsRepeated(String secondVersion) {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().add(HttpHeaderNames.SEC_WEBSOCKET_VERSION, secondVersion);

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should reject the handshake").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldRespondWithBadRequestAndCloseWhenKeyIsMissing() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().remove(HttpHeaderNames.SEC_WEBSOCKET_KEY);

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should reject the handshake").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldRespondWithBadRequestAndCloseWhenNettyRejectsHandshake() {
        // The token list passes the server's own check, while Netty requires the value to be exactly "websocket"
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.UPGRADE, "websocket, h2c");

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should reject the handshake").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldRespondWithUpgradeRequiredAndCloseWhenVersionIsUnsupported() {
        FullHttpRequest request = Util.createHttpRequest("/chat");
        request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_VERSION, "99");

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should require another version").isEqualTo(HttpResponseStatus.UPGRADE_REQUIRED);
        assertThat(result.response().headers().get(HttpHeaderNames.SEC_WEBSOCKET_VERSION))
            .as("Should name the supported version")
            .isEqualTo("13");
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
    }

    @Test
    void shouldRespondWithBadRequestAndCloseWhenMethodIsNotGet() {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.POST, "/chat");
        request.headers().set(Util.getDefaultHeaders());

        PipelineResult result = sendRequestThroughPipeline(request);

        assertThat(result.response().status()).as("Should reject the handshake").isEqualTo(HttpResponseStatus.BAD_REQUEST);
        assertThat(result.channelOpen()).as("Connection should be closed").isFalse();
    }

    @Test
    void shouldHandleFramesSentInSameReadAsUpgradeRequestAfterSessionOpens() {
        List<String> events = new ArrayList<>();
        server
            .onOpen(_ -> events.add("open"))
            .onMessage((_, message) -> events.add(message));
        EmbeddedChannel requestEncoder = Util.newEmbeddedChannel(new HttpRequestEncoder());
        requestEncoder.writeOutbound(Util.createHttpRequest("/chat"));
        EmbeddedChannel frameEncoder = Util.newEmbeddedChannel(new WebSocket13FrameEncoder(true));
        frameEncoder.writeOutbound(new TextWebSocketFrame("first"), new TextWebSocketFrame("second"));
        CompositeByteBuf read = Unpooled.compositeBuffer();
        ByteBuf buffer;

        while ((buffer = requestEncoder.readOutbound()) != null) {
            read.addComponent(true, buffer);
        }
        while ((buffer = frameEncoder.readOutbound()) != null) {
            read.addComponent(true, buffer);
        }

        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        channel.writeInbound(read);
        channel.releaseOutbound();

        assertThat(events).as("Messages should follow the opening of the session").containsExactly("open", "first", "second");
    }

    @Test
    void shouldFlushPongForPingSentInSameReadAsUpgradeRequestWhenResponseIsWrittenLater() {
        EmbeddedChannel requestEncoder = Util.newEmbeddedChannel(new HttpRequestEncoder());
        requestEncoder.writeOutbound(Util.createHttpRequest("/chat"));
        EmbeddedChannel frameEncoder = Util.newEmbeddedChannel(new WebSocket13FrameEncoder(true));
        frameEncoder.writeOutbound(new PingWebSocketFrame(Unpooled.copiedBuffer("ping", StandardCharsets.UTF_8)));
        CompositeByteBuf read = Unpooled.compositeBuffer();
        ByteBuf buffer;

        while ((buffer = requestEncoder.readOutbound()) != null) {
            read.addComponent(true, buffer);
        }
        while ((buffer = frameEncoder.readOutbound()) != null) {
            read.addComponent(true, buffer);
        }

        // The 101 response leaves the server after the read that carried the Ping, like behind a full socket buffer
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
        assertThat(opened).as("Session should open once the response is written").isEmpty();

        holding.set(false);
        channel.flush();

        assertThat(opened).as("Session should be opened").hasSize(1);
        assertThat(channel.isOpen()).as("Connection should stay open").isTrue();
        assertThat(channel.unsafe().outboundBuffer().totalPendingWriteBytes()).as("The Pong should be flushed").isZero();
        assertThat(readFramesAfterResponse(channel)).as("Written frames").singleElement().isInstanceOf(PongWebSocketFrame.class);
    }

    @Test
    void shouldCloseAfterCloseTimeoutWithoutOpeningSessionWhenFrameFailsConnectionBeforeResponseIsWritten() {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        channel.freezeTime();
        HeldWrites held = new HeldWrites();
        channel.pipeline().addFirst(held);

        channel.writeInbound(encode(new HttpRequestEncoder(), Util.createHttpRequest("/chat")));
        int responseWrites = held.size();
        // The frame decoder rejects a frame without a mask right away, the other frames wait for the session.
        // With reads stopped, such a frame still arrives in a later TLS record of the read that carried the request.
        channel.writeInbound(encode(new WebSocket13FrameEncoder(false), new TextWebSocketFrame("unmasked")));

        // Only the response leaves, the close frame for the violation stays behind a client that does not read
        held.write(responseWrites);

        assertThat(opened).as("A failed connection should open no session").isEmpty();
        assertThat(channel.isOpen()).as("Should wait for the close frame to be written").isTrue();

        channel.advanceTimeBy(5, TimeUnit.SECONDS);
        channel.runScheduledPendingTasks();
        held.release();

        assertThat(opened).as("A failed connection should open no session").isEmpty();
        assertThat(channel.isOpen()).as("Should close after the close timeout").isFalse();
    }

    @Test
    void shouldAnswerUpgradeBeforeFailingConnectionForUnmaskedFrameSentInSameReadAsUpgradeRequest() {
        List<Throwable> failures = new ArrayList<>();
        server.onError((_, failure) -> failures.add(failure));
        CompositeByteBuf read = Unpooled.compositeBuffer()
            .addComponent(true, encode(new HttpRequestEncoder(), Util.createHttpRequest("/chat")))
            .addComponent(true, encode(new WebSocket13FrameEncoder(false), new TextWebSocketFrame("unmasked")));

        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        channel.writeInbound(read);

        // The frame is decoded before Netty has added its frame encoder
        assertThat(readFramesAfterResponse(channel)).as("Frames after the 101 response").singleElement()
            .isInstanceOf(CloseWebSocketFrame.class);
        assertThat(failures).as("Should report the violation once").singleElement()
            .isInstanceOfSatisfying(CorruptedWebSocketFrameException.class, violation ->
                assertThat(violation.closeStatus()).as("Close status").isEqualTo(WebSocketCloseStatus.PROTOCOL_ERROR));
        assertThat(opened).as("A failed connection should open no session").isEmpty();
        assertThat(channel.isOpen()).as("Connection should be closed").isFalse();
    }

    @Test
    void shouldStopReadingUntilResponseIsWritten() {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        HeldWrites held = new HeldWrites();
        channel.pipeline().addFirst(held);

        channel.writeInbound(encode(new HttpRequestEncoder(), Util.createHttpRequest("/chat")));

        assertThat(channel.config().isAutoRead()).as("Should not read while the response is pending").isFalse();

        held.write(held.size());

        assertThat(opened).as("Session should be opened").hasSize(1);
        assertThat(channel.config().isAutoRead()).as("Should read again once the session is opened").isTrue();
    }

    @Test
    void shouldOpenSessionBeforeFailingItForInvalidFrameSentInSameReadAsUpgradeRequest() {
        List<String> events = new ArrayList<>();
        server
            .onOpen(_ -> events.add("open"))
            .onMessage((_, message) -> events.add(message))
            .onError((_, failure) -> events.add("error " + failure.getClass().getSimpleName()))
            .onClose((_, _, code) -> events.add("close " + code));
        CompositeByteBuf read = Unpooled.compositeBuffer()
            .addComponent(true, encode(new HttpRequestEncoder(), Util.createHttpRequest("/chat")))
            .addComponent(true, encode(new WebSocket13FrameEncoder(true), new TextWebSocketFrame("first"), invalidUtf8Frame()));

        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        channel.writeInbound(read);
        channel.releaseOutbound();

        assertThat(events).as("Frames should be validated once the session is opened").containsExactly("open", "first", "error CorruptedWebSocketFrameException", "close 1007");
    }

    @Test
    void shouldReleaseHeldFramesWhenConnectionClosesBeforeResponseIsWritten() {
        List<String> received = new ArrayList<>();
        server.onMessage((_, message) -> received.add(message));
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        HeldWrites held = new HeldWrites();
        channel.pipeline().addFirst(held);
        channel.writeInbound(encode(new HttpRequestEncoder(), Util.createHttpRequest("/chat")));
        List<WebSocketFrame> frames = new ArrayList<>();
        channel.pipeline().addBefore("framesBeforeOpen", "frames", new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext context, Object message) {
                if (message instanceof WebSocketFrame frame) {
                    frames.add(frame);
                }
                context.fireChannelRead(message);
            }
        });

        channel.writeInbound(encode(new WebSocket13FrameEncoder(true), new TextWebSocketFrame("held")));
        channel.close();
        held.release();

        assertThat(frames).as("Held frames").singleElement()
            .satisfies(frame -> assertThat(frame.refCnt()).as("Reference count").isZero());
        assertThat(received).as("Messages should not be handled without a session").isEmpty();
        assertThat(opened).as("Session should not be opened").isEmpty();
    }

    @Test
    void shouldIgnoreNextRequestWhenServerRejectsHandshake() {
        List<Integer> rejections = observeRejections();
        List<String> upgrades = observeUpgrades();

        List<Integer> responses = sendInOneRead(Util.createHttpRequest("/other"), Util.createHttpRequest("/chat"));

        assertThat(responses).as("Responses").containsExactly(400);
        assertThat(rejections).as("Rejections the observer sees").containsExactly(400);
        assertThat(upgrades).as("Requests the upgrade handler sees").isEmpty();
    }

    @Test
    void shouldIgnoreNextRequestWhenUpgradeHandlerRejectsUpgrade() {
        List<String> tokens = new ArrayList<>();

        server.onUpgrade((request, response) -> {
            String token = request.getQueryParameters().get("token").getFirst();

            tokens.add(token);
            response.setStatus(403);
            return token.equals("valid") ? UpgradeResult.accept(null) : UpgradeResult.reject();
        });

        List<Integer> responses = sendInOneRead(
            Util.createHttpRequest("/chat?token=invalid"),
            Util.createHttpRequest("/chat?token=valid")
        );

        assertThat(responses).as("Responses").containsExactly(403);
        assertThat(tokens).as("Tokens the upgrade handler sees").containsExactly("invalid");
    }

    @Test
    void shouldIgnoreNextRequestWhenExpectationIsUnsupported() {
        List<Integer> rejections = observeRejections();
        List<String> upgrades = observeUpgrades();
        FullHttpRequest first = Util.createHttpRequest("/chat");

        first.headers().set(HttpHeaderNames.EXPECT, "unsupported");

        List<Integer> responses = sendInOneRead(first, Util.createHttpRequest("/chat"));

        assertThat(responses).as("Responses").containsExactly(417);
        assertThat(rejections).as("Rejections the observer sees").containsExactly(417);
        assertThat(upgrades).as("Requests the upgrade handler sees").isEmpty();
    }

    @Test
    void shouldIgnoreNextRequestWithExpectationWhenServerRejectsHandshake() {
        List<Integer> rejections = observeRejections();
        FullHttpRequest second = Util.createHttpRequest("/chat");

        second.headers().set(HttpHeaderNames.EXPECT, "unsupported");

        List<Integer> responses = sendInOneRead(Util.createHttpRequest("/other"), second);

        assertThat(responses).as("Responses").containsExactly(400);
        assertThat(rejections).as("Rejections the observer sees").containsExactly(400);
    }

    @Test
    void shouldReleaseBodyOfNextRequestWhenServerRejectsHandshake() {
        // One array, so the decoder passes the body on as a slice of it instead of copying it first
        ByteBuf read = Unpooled.copiedBuffer(
            "GET /other HTTP/1.1\r\nHost: localhost\r\n\r\n"
                + "GET /chat HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\n\r\nbody",
            StandardCharsets.US_ASCII
        );
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        channel.writeInbound(read);

        assertThat(read.refCnt()).as("Reference count of the read").isZero();
    }

    private List<String> observeUpgrades() {
        List<String> paths = new ArrayList<>();

        server.onUpgrade((request, _) -> {
            paths.add(request.getPath());
            return UpgradeResult.accept(null);
        });
        return paths;
    }

    /**
     * Sends the requests in one read and returns the status codes of the responses.
     * The server never sees its writes complete, like for a client that does not read,
     * so the connection is still open when it gets to the second request.
     */
    private List<Integer> sendInOneRead(FullHttpRequest first, FullHttpRequest second) {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        channel.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
            @Override
            public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
                context.write(message);
            }
        });

        channel.writeInbound(encode(new HttpRequestEncoder(), first, second));

        List<Integer> statuses = new ArrayList<>();
        HttpResponse response;

        while ((response = Util.readResponseFromServer(channel)) != null) {
            statuses.add(response.status().code());
        }
        return statuses;
    }

    private static TextWebSocketFrame invalidUtf8Frame() {
        return new TextWebSocketFrame(Unpooled.wrappedBuffer(new byte[]{(byte) 0xff}));
    }

    /**
     * Encodes the messages the way a client does and returns the bytes as one buffer.
     */
    private static ByteBuf encode(ChannelHandler encoder, Object... messages) {
        EmbeddedChannel client = Util.newEmbeddedChannel(encoder);
        client.writeOutbound(messages);
        CompositeByteBuf encoded = Unpooled.compositeBuffer();
        ByteBuf buffer;

        while ((buffer = client.readOutbound()) != null) {
            encoded.addComponent(true, buffer);
        }
        return encoded;
    }

    /**
     * Holds the writes of the server back, like a socket whose buffer is full, and lets them out one by one.
     */
    private static final class HeldWrites extends ChannelOutboundHandlerAdapter {

        private final Deque<Map.Entry<Object, ChannelPromise>> writes = new ArrayDeque<>();
        private ChannelHandlerContext context;

        @Override
        public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
            this.context = context;
            writes.add(Map.entry(message, promise));
        }

        int size() {
            return writes.size();
        }

        void write(int count) {
            for (int i = 0; i < count; i++) {
                Map.Entry<Object, ChannelPromise> write = writes.remove();
                context.writeAndFlush(write.getKey(), write.getValue());
            }
        }

        void release() {
            writes.forEach(write -> ReferenceCountUtil.release(write.getKey()));
            writes.clear();
        }
    }

    /**
     * Decodes the HTTP response the server wrote and then the WebSocket frames following it.
     */
    private static List<WebSocketFrame> readFramesAfterResponse(EmbeddedChannel channel) {
        EmbeddedChannel client = Util.newEmbeddedChannel(new HttpResponseDecoder());
        ByteBuf buffer;

        while ((buffer = channel.readOutbound()) != null) {
            client.writeInbound(buffer);
        }
        assertThat(client.<Object>readInbound()).as("Response").isInstanceOf(HttpResponse.class);

        // After the 101 response the decoder passes the remaining bytes through
        EmbeddedChannel frameDecoder = Util.newEmbeddedChannel(new WebSocket13FrameDecoder(false, true, 65536));
        Object remaining;

        while ((remaining = client.readInbound()) != null) {
            if (remaining instanceof ByteBuf bytes) {
                frameDecoder.writeInbound(bytes);
            } else {
                ReferenceCountUtil.release(remaining);
            }
        }

        List<WebSocketFrame> frames = new ArrayList<>();
        WebSocketFrame frame;

        while ((frame = frameDecoder.readInbound()) != null) {
            frames.add(frame);
            frame.release();
        }
        return frames;
    }

    @Test
    void shouldIgnoreFrameWhenHandshakeHasNotCompleted() {
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        channel.writeInbound(new TextWebSocketFrame("hello"));

        assertThat(channel.isOpen()).as("Connection should stay open").isTrue();
        assertThat(channel.<Object>readOutbound()).as("Should not respond").isNull();
    }
}
