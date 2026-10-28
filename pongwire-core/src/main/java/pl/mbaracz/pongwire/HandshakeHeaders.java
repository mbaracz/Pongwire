package pl.mbaracz.pongwire;

import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;

import java.util.Base64;
import java.util.List;

/**
 * Checks of the Sec-WebSocket headers of an upgrade request that Netty leaves out.
 * Netty reads the first of repeated header lines, and RFC 6455 allows the key and the version once per request
 * (sections 11.3.1 and 11.3.5).
 */
final class HandshakeHeaders {

    private HandshakeHeaders() {
    }

    /**
     * Returns whether the request has one Sec-WebSocket-Key header with a Base64-encoded 16-byte value
     * (RFC 6455, section 4.1).
     */
    static boolean hasValidKey(HttpRequest request) {
        List<String> keys = request.headers().getAll(HttpHeaderNames.SEC_WEBSOCKET_KEY);

        try {
            return keys.size() == 1 && Base64.getDecoder().decode(keys.getFirst()).length == 16;
        } catch (IllegalArgumentException ignored) {
            return false;
        }
    }

    /**
     * Returns whether the request has more than one Sec-WebSocket-Version header.
     */
    static boolean repeatsVersion(HttpRequest request) {
        return request.headers().getAll(HttpHeaderNames.SEC_WEBSOCKET_VERSION).size() > 1;
    }

    /**
     * Checks that the client requests one of the configured subprotocols.
     * The header may list several, separated by commas (RFC 6455, section 4.1).
     *
     * @param request   the HTTP request.
     * @param supported the configured subprotocols.
     * @return true if one of the requested subprotocols is supported.
     */
    static boolean requestsSupportedSubprotocol(HttpRequest request, List<String> supported) {
        String header = request.headers().get(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL);

        if (header == null) {
            return false;
        }

        for (String requested : header.split(",")) {
            if (supported.contains(requested.trim())) {
                return true;
            }
        }
        return false;
    }
}
