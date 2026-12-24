package pl.mbaracz.pongwire;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.websocketx.WebSocketVersion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

/**
 * Rejects requests the server does not upgrade.
 * Every response has no body and announces that the connection is closed after it (RFC 9112, section 9.6).
 */
final class HandshakeRejection {

    private static final Logger LOGGER = LoggerFactory.getLogger(HandshakeRejection.class);

    private HandshakeRejection() {
    }

    /**
     * Reports the rejection to the observer, sends the response and closes the connection.
     *
     * @param context  the channel handler context.
     * @param response the response that rejects the request.
     * @param observer the observer of the server, or null.
     * @return the future of the write, notified after the connection is closed.
     */
    static ChannelFuture send(
        ChannelHandlerContext context,
        FullHttpResponse response,
        WebSocketServerObserver<?, ?> observer
    ) {
        report(response.status(), observer);
        return context.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
    }

    /**
     * Reports a rejection to the observer, if any.
     * Its exceptions are only logged, so a failing observer does not keep the response from being written.
     */
    static void report(HttpResponseStatus status, WebSocketServerObserver<?, ?> observer) {
        if (observer == null) {
            return;
        }

        try {
            observer.handshakeRejected(status.code());
        } catch (Throwable exception) {
            LOGGER.warn("WebSocket server observer failed", exception);
        }
    }

    /**
     * Creates a response with the status.
     */
    static FullHttpResponse response(HttpResponseStatus status) {
        return response(status, Map.of());
    }

    /**
     * Creates a response with the status and the headers.
     * Connection, Content-Length and Transfer-Encoding among the headers are not kept.
     *
     * @throws IllegalArgumentException if a header name or value is not valid.
     */
    static FullHttpResponse response(HttpResponseStatus status, Map<String, List<String>> headers) {
        FullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, Unpooled.EMPTY_BUFFER);
        headers.forEach((name, values) -> response.headers().add(name, values));
        response.headers().remove(HttpHeaderNames.TRANSFER_ENCODING);

        // A response with the Upgrade header lists it as a connection option too (RFC 9110, section 7.8)
        if (response.headers().contains(HttpHeaderNames.UPGRADE)) {
            response.headers().set(HttpHeaderNames.CONNECTION, List.of(HttpHeaderValues.UPGRADE, HttpHeaderValues.CLOSE));
        } else {
            response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
        }

        // A 1xx or 204 response must not carry the length, and a 304 response only that of the
        // response it stands for (RFC 9110, section 8.6)
        boolean withoutLength = status.codeClass() == HttpStatusClass.INFORMATIONAL
            || status.code() == HttpResponseStatus.NO_CONTENT.code()
            || status.code() == HttpResponseStatus.NOT_MODIFIED.code();

        if (withoutLength) {
            response.headers().remove(HttpHeaderNames.CONTENT_LENGTH);
        } else {
            response.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0);
        }
        return response;
    }

    /**
     * Creates the 426 response to a handshake of another version than RFC 6455, naming the supported one
     * (RFC 6455, section 4.4). A 426 response carries the Upgrade header (RFC 9110, section 15.5.22).
     */
    static FullHttpResponse unsupportedVersion() {
        return response(HttpResponseStatus.UPGRADE_REQUIRED, Map.of(
            HttpHeaderNames.UPGRADE.toString(), List.of(HttpHeaderValues.WEBSOCKET.toString()),
            HttpHeaderNames.SEC_WEBSOCKET_VERSION.toString(), List.of(WebSocketVersion.V13.toHttpHeaderValue())
        ));
    }
}
