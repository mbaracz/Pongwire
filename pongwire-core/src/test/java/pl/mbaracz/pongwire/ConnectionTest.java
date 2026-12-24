package pl.mbaracz.pongwire;

import io.netty.buffer.ByteBuf;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.*;
import io.netty.util.CharsetUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageDecoder;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageEncoder;

import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

class ConnectionTest {

    private WebSocketServer<String, Object> server;

    @BeforeEach
    void setUp() {
        server = new WebSocketServer<String, Object>()
            .configure(configurer -> configurer
                    .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
                    .setMessageEncoder(PlainTextMessageEncoder.INSTANCE)
            );
    }

    @Nested
    class PathTests {
        @Test
        void shouldUpgradeConnectionWhenPathIsValid() {
            EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

            // Construct http request
            String path = "/";
            FullHttpRequest request = Util.createHttpRequest(path);

            // Send request
            channel.writeInbound(request);

            // Assert connection was upgraded
            Object outboundMessage = channel.readOutbound();
            assertThat(outboundMessage).isInstanceOf(ByteBuf.class);
            ByteBuf buffer = (ByteBuf) outboundMessage;
            String responseContent = buffer.toString(CharsetUtil.UTF_8);
            assertThat(responseContent).contains("101 Switching Protocols");
            buffer.release();
        }

        @Test
        void shouldCloseConnectionWhenPathIsInvalid() {
            EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

            // Construct http request
            String path = "/foo";
            FullHttpRequest request = Util.createHttpRequest(path);

            // Send request
            channel.writeInbound(request);

            // Read response
            HttpResponse response = Util.readResponseFromServer(channel);

            // Assert expected behaviour
            assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
            assertThat(channel.isOpen()).as("Channel should be closed").isFalse();
            assertThat(channel.isActive()).as("Channel should not be active").isFalse();
        }
    }

    @Nested
    class CustomPathTests {

        private WebSocketServer<String, Object> customPathServer;

        @BeforeEach
        void setUp() {
            customPathServer = new WebSocketServer<String, Object>("/foo")
                .configure(configurer -> configurer
                        .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
                        .setMessageEncoder(PlainTextMessageEncoder.INSTANCE)
                );
        }

        @Test
        void shouldOpenConnectionWhenCustomPathIsValid() {
            EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(customPathServer));

            // Construct http request
            String path = "/foo";
            FullHttpRequest request = Util.createHttpRequest(path);

            // Send request
            channel.writeInbound(request);

            // Assert expected behaviour
            assertThat(channel.isOpen()).as("Channel should be opened").isTrue();
            assertThat(channel.isActive()).as("Channel should be active").isTrue();
        }

        @Test
        void shouldCloseConnectionWhenCustomPathIsInvalid() {
            EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(customPathServer));

            // Construct http request
            String path = "/";
            FullHttpRequest request = Util.createHttpRequest(path);

            // Send request
            channel.writeInbound(request);

            // Read response
            HttpResponse response = Util.readResponseFromServer(channel);

            // Assert expected behaviour
            assertThat(response.status()).as("Should receive bad request response").isEqualTo(HttpResponseStatus.BAD_REQUEST);
            assertThat(channel.isOpen()).as("Channel should be closed").isFalse();
            assertThat(channel.isActive()).as("Channel should not be active").isFalse();
        }
    }

    @Nested
    class OriginTests {
        @Test
        void shouldOpenConnectionWhenOriginIsValidViaPattern() {
            server.configure(configurer -> configurer.setAllowedOriginPattern(Pattern.compile("^(http|https)://example\\.com$")));

            EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

            // Construct http request
            String path = "/";
            FullHttpRequest request = Util.createHttpRequest(path);

            // Add origin header
            request.headers().add(HttpHeaderNames.ORIGIN, "http://example.com");

            // Send request
            channel.writeInbound(request);

            // Assert expected behavior
            assertThat(channel.isOpen()).as("Channel should be open").isTrue();
            assertThat(channel.isActive()).as("Channel should be active").isTrue();
        }

        @Test
        void shouldForbidConnectionWhenOriginIsInvalidViaPattern() {
            server.configure(configurer -> configurer.setAllowedOriginPattern(Pattern.compile("^(http|https)://example\\.com$")));

            EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

            // Construct http request
            String path = "/";
            FullHttpRequest request = Util.createHttpRequest(path);

            // Add origin header
            request.headers().add(HttpHeaderNames.ORIGIN, "http://wrong.com");

            // Send request
            channel.writeInbound(request);

            // Assert expected behavior
            HttpResponse response = Util.readResponseFromServer(channel);
            assertThat(response.status()).as("Should receive forbidden response").isEqualTo(HttpResponseStatus.FORBIDDEN);
            assertThat(channel.isOpen()).as("Channel should be closed").isFalse();
            assertThat(channel.isActive()).as("Channel should not be active").isFalse();
        }

        @Test
        void shouldOpenConnectionWhenOriginIsValid() {
            server.configure(configurer -> configurer.setAllowedOrigins("http://example.com"));

            EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

            // Construct http request
            String path = "/";
            FullHttpRequest request = Util.createHttpRequest(path);

            // Add origin header
            request.headers().add(HttpHeaderNames.ORIGIN, "http://example.com");

            // Send request
            channel.writeInbound(request);

            // Assert expected behavior
            assertThat(channel.isOpen()).as("Channel should be open").isTrue();
            assertThat(channel.isActive()).as("Channel should be active").isTrue();
        }

        @Test
        void shouldForbidConnectionWhenOriginIsInvalid() {
            server.configure(configurer -> configurer.setAllowedOrigins("http://example.com"));

            EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

            // Construct http request
            String path = "/";
            FullHttpRequest request = Util.createHttpRequest(path);

            // Add origin header
            request.headers().add(HttpHeaderNames.ORIGIN, "http://wrong.com");

            // Send request
            channel.writeInbound(request);

            // Assert expected behavior
            HttpResponse response = Util.readResponseFromServer(channel);
            assertThat(response.status()).as("Should receive forbidden response").isEqualTo(HttpResponseStatus.FORBIDDEN);
            assertThat(channel.isOpen()).as("Channel should be closed").isFalse();
            assertThat(channel.isActive()).as("Channel should not be active").isFalse();
        }

        @Test
        void shouldForbidConnectionWhenOriginIsNotProvided() {
            server.configure(configurer -> configurer.setAllowedOrigins("http://example.com"));

            EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

            // Construct http request
            String path = "/";
            FullHttpRequest request = Util.createHttpRequest(path);

            // Send request
            channel.writeInbound(request);

            // Assert expected behavior
            HttpResponse response = Util.readResponseFromServer(channel);
            assertThat(response.status()).as("Should receive forbidden response").isEqualTo(HttpResponseStatus.FORBIDDEN);
            assertThat(channel.isOpen()).as("Channel should be closed").isFalse();
            assertThat(channel.isActive()).as("Channel should not be active").isFalse();
        }

        /**
         * Sends an upgrade request with the given Origin header, or none, and returns the response status.
         */
        private HttpResponseStatus upgradeWithOrigin(String origin) {
            EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
            FullHttpRequest request = Util.createHttpRequest("/");
            if (origin != null) {
                request.headers().add(HttpHeaderNames.ORIGIN, origin);
            }
            channel.writeInbound(request);

            return Util.readResponseFromServer(channel).status();
        }

        @ParameterizedTest
        @ValueSource(strings = {"https://app.example.com", "https://pr-1.preview.example.com"})
        void shouldAcceptOriginInListOrMatchingPatternWhenBothAreSet(String origin) {
            server.configure(configurer -> configurer
                .setAllowedOrigins("https://app.example.com")
                .setAllowedOriginPattern(Pattern.compile("https://[a-z0-9-]+\\.preview\\.example\\.com"))
            );

            assertThat(upgradeWithOrigin(origin)).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        }

        @Test
        void shouldForbidOriginInNeitherListNorPattern() {
            server.configure(configurer -> configurer
                .setAllowedOrigins("https://app.example.com")
                .setAllowedOriginPattern(Pattern.compile("https://[a-z0-9-]+\\.preview\\.example\\.com"))
            );

            assertThat(upgradeWithOrigin("https://evil.example")).as("Should forbid").isEqualTo(HttpResponseStatus.FORBIDDEN);
        }

        @Test
        void shouldAcceptMissingOriginWhenItIsAllowed() {
            server.configure(configurer -> configurer.setAllowedOrigins("https://app.example.com").setAllowMissingOrigin(true));

            assertThat(upgradeWithOrigin(null)).as("Should switch protocols").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
            assertThat(upgradeWithOrigin("https://evil.example")).as("Other origins stay forbidden").isEqualTo(HttpResponseStatus.FORBIDDEN);
        }

        @Test
        void shouldAcceptAnyOriginWhenOriginsAreNotConfigured() {
            assertThat(upgradeWithOrigin(null)).as("Without origin").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
            assertThat(upgradeWithOrigin("https://evil.example")).as("Any origin").isEqualTo(HttpResponseStatus.SWITCHING_PROTOCOLS);
        }
    }
}
