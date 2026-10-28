package pl.mbaracz.pongwire;

import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.regex.Pattern;

/**
 * Validation of the request target and the host of an upgrade request.
 */
final class RequestTarget {

    // The characters of a host name, an IPv4 address or a bracketed IPv6 address, with an optional port
    // (RFC 3986, section 3.2.2). isValidHost() checks what the characters alone do not show.
    private static final Pattern HOST = Pattern.compile("(\\[[0-9A-Fa-f:.]+]|[A-Za-z0-9._~%!$&'()*+,;=-]+)(:[0-9]*)?");

    private RequestTarget() {
    }

    /**
     * Returns the raw path of the request target without its query string.
     * The origin form is accepted, e.g. {@code /chat?token=1}, and the absolute form with an http or https scheme,
     * which RFC 6455 (section 4.1) allows and a client behind a proxy sends.
     * An absolute target is rewritten to its origin form, so the upgrade request sees the same path and query,
     * and its host replaces the Host header.
     * A fragment is not allowed in either form (RFC 6455, section 3), and a target like {@code //evil.example/chat}
     * parses with an authority, so it does not match {@code /chat} either.
     *
     * @param request the HTTP request.
     * @return the request path, or null if the request target is malformed or in neither form.
     */
    static String getPath(FullHttpRequest request) {
        URI uri;

        try {
            uri = URI.create(request.uri());
        } catch (IllegalArgumentException ignored) {
            return null;
        }

        if (uri.getRawFragment() != null) {
            return null;
        }

        if (request.uri().startsWith("/")) {
            return uri.getRawAuthority() == null ? uri.getRawPath() : null;
        }

        String scheme = uri.getScheme();
        boolean http = "http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme);

        // Java reads an authority it cannot parse as a host, like an empty host or a port that is no number,
        // as an opaque name, and one with user information is not allowed in HTTP (RFC 9110, section 4.2.4)
        if (!http || uri.getRawAuthority() == null || !isValidHost(uri.getRawAuthority()) || uri.getRawPath() == null) {
            return null;
        }

        // An absolute target without a path means the root (RFC 9112, section 3.2.2)
        String path = uri.getRawPath().isEmpty() ? "/" : uri.getRawPath();
        request.setUri(uri.getRawQuery() == null ? path : path + "?" + uri.getRawQuery());
        // The host of an absolute target replaces the Host header (RFC 9112, section 3.2.2)
        request.headers().set(HttpHeaderNames.HOST, uri.getRawAuthority());
        return path;
    }

    /**
     * Checks the syntax of a host with an optional port, as in the Host header (RFC 9112, section 3.2).
     *
     * @param host the host and optional port.
     * @return true if the host is a valid host name or address.
     */
    static boolean isValidHost(String host) {
        if (!HOST.matcher(host).matches()) {
            return false;
        }

        if (host.startsWith("[")) {
            try {
                // Java checks the structure of the address, e.g. the number of its groups
                new URI("http://" + host.substring(0, host.indexOf(']') + 1));
                return true;
            } catch (URISyntaxException exception) {
                return false;
            }
        }

        // A percent sign starts an escape of two hexadecimal digits
        for (int percent = host.indexOf('%'); percent >= 0; percent = host.indexOf('%', percent + 3)) {
            if (percent + 2 >= host.length()
                || Character.digit(host.charAt(percent + 1), 16) < 0
                || Character.digit(host.charAt(percent + 2), 16) < 0) {
                return false;
            }
        }
        return true;
    }
}
