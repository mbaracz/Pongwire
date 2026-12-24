package pl.mbaracz.pongwire;

import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.websocketx.WebSocketVersion;
import pl.mbaracz.pongwire.configuration.WebSocketServerConfiguration;

import java.util.List;
import java.util.regex.Pattern;

/**
 * Decides whether an HTTP request can become a WebSocket connection, before the upgrade handler is asked.
 */
final class HandshakeCheck {

    private HandshakeCheck() {
    }

    /**
     * Returns the response to a request that cannot be upgraded.
     * The first fault found decides the status.
     * An absolute request target is rewritten to its origin form and its host replaces the Host header.
     * Repeated subprotocol headers are joined into one.
     *
     * @param request       the HTTP request.
     * @param path          the path of the server.
     * @param configuration the configuration of the server.
     * @param stopping      true if the server is stopping.
     * @return the response that rejects the request, or null if it can be upgraded.
     */
    static FullHttpResponse findRejection(
        FullHttpRequest request,
        String path,
        WebSocketServerConfiguration<?> configuration,
        boolean stopping
    ) {
        // stop() closes only the sessions opened before it, so a stopping server opens no new ones
        if (stopping) {
            return HandshakeRejection.response(HttpResponseStatus.SERVICE_UNAVAILABLE);
        }

        if (!isUpgradeRequest(request, path)) {
            return HandshakeRejection.response(HttpResponseStatus.BAD_REQUEST);
        }

        if (!isUpgradeFromAllowedOrigin(request, configuration)) {
            return HandshakeRejection.response(HttpResponseStatus.FORBIDDEN);
        }

        if (HandshakeHeaders.repeatsVersion(request)) {
            return HandshakeRejection.response(HttpResponseStatus.BAD_REQUEST);
        }

        String version = request.headers().get(HttpHeaderNames.SEC_WEBSOCKET_VERSION);

        // Only RFC 6455 is supported.
        // The drafts 7 and 8 send their own version, and a Hixie handshake sends none.
        if (!WebSocketVersion.V13.toHttpHeaderValue().equals(version)) {
            return HandshakeRejection.unsupportedVersion();
        }

        if (!HandshakeHeaders.hasValidKey(request)) {
            return HandshakeRejection.response(HttpResponseStatus.BAD_REQUEST);
        }

        // Netty reads only the first line of the header when it selects the subprotocol
        List<String> requestedSubprotocols = request.headers().getAll(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL);
        if (requestedSubprotocols.size() > 1) {
            request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL, String.join(", ", requestedSubprotocols));
        }

        List<String> supportedSubprotocols = configuration.getSubprotocols();

        if (!supportedSubprotocols.isEmpty() && !HandshakeHeaders.requestsSupportedSubprotocol(request, supportedSubprotocols)) {
            return HandshakeRejection.response(HttpResponseStatus.BAD_REQUEST);
        }

        return null;
    }

    private static boolean isUpgradeRequest(FullHttpRequest request, String path) {
        if (request.method() != HttpMethod.GET) return false;
        if (request.decoderResult().isFailure()) return false;

        // The opening handshake needs HTTP/1.1 or later and a Host header (RFC 6455, section 4.1),
        // exactly one and with the syntax of a host and an optional port (RFC 9112, section 3.2)
        if (request.protocolVersion().compareTo(HttpVersion.HTTP_1_1) < 0) return false;
        List<String> hosts = request.headers().getAll(HttpHeaderNames.HOST);
        if (hosts.size() != 1 || !RequestTarget.isValidHost(hosts.getFirst())) return false;

        // Both headers are comma separated token lists compared case-insensitively (RFC 6455, section 4.2.1)
        HttpHeaders headers = request.headers();
        if (!headers.containsValue(HttpHeaderNames.UPGRADE, HttpHeaderValues.WEBSOCKET, true)) return false;
        if (!headers.containsValue(HttpHeaderNames.CONNECTION, HttpHeaderValues.UPGRADE, true)) return false;

        // Last, because the host of an absolute target replaces the Host header checked above
        return path.equals(RequestTarget.getPath(request));
    }

    private static boolean isUpgradeFromAllowedOrigin(FullHttpRequest request, WebSocketServerConfiguration<?> configuration) {
        List<String> allowedOrigins = configuration.getAllowedOrigins();
        Pattern allowedOriginPattern = configuration.getAllowedOriginPattern();

        if (allowedOrigins == null && allowedOriginPattern == null) {
            return true;
        }

        String origin = request.headers().get(HttpHeaderNames.ORIGIN);

        if (origin == null) {
            return configuration.isAllowMissingOrigin();
        }

        return allowedOrigins != null && allowedOrigins.contains(origin)
            || allowedOriginPattern != null && allowedOriginPattern.matcher(origin).matches();
    }
}
