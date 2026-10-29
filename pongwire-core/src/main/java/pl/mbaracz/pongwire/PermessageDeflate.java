package pl.mbaracz.pongwire;

import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.DecoderResult;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.websocketx.extensions.WebSocketExtensionData;
import io.netty.handler.codec.http.websocketx.extensions.WebSocketExtensionDecoder;
import io.netty.handler.codec.http.websocketx.extensions.WebSocketExtensionEncoder;
import io.netty.handler.codec.http.websocketx.extensions.WebSocketExtensionFilter;
import io.netty.handler.codec.http.websocketx.extensions.WebSocketExtensionFilterProvider;
import io.netty.handler.codec.http.websocketx.extensions.WebSocketServerExtension;
import io.netty.handler.codec.http.websocketx.extensions.WebSocketServerExtensionHandler;
import io.netty.handler.codec.http.websocketx.extensions.WebSocketServerExtensionHandshaker;
import io.netty.handler.codec.http.websocketx.extensions.compression.PerMessageDeflateServerExtensionHandshaker;
import pl.mbaracz.pongwire.configuration.WebSocketServerConfiguration;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Negotiation of the permessage-deflate extension (RFC 7692) during the opening handshake.
 */
final class PermessageDeflate {

    private static final String SERVER_MAX_WINDOW_BITS = "server_max_window_bits";
    private static final String SERVER_NO_CONTEXT_TAKEOVER = "server_no_context_takeover";
    private static final Pattern WINDOW_BITS = Pattern.compile("8|9|1[0-5]");

    // A token (RFC 9110, section 5.6.2), and a parameter with an optional value that is a token, possibly quoted
    // (RFC 6455, section 9.1). Whitespace is allowed around the equals sign (RFC 2616, section 2.1).
    // The quantifiers repeat character classes only: a repeated group would recurse once per character of a
    // header the client controls. The escapes of a quoted value are checked in code for the same reason.
    private static final String TOKEN_CHARACTERS = "!#$%&'*+.^_`|~0-9A-Za-z-";
    private static final Pattern TOKEN = Pattern.compile("[" + TOKEN_CHARACTERS + "]+");
    private static final Pattern PARAMETER = Pattern.compile(
        "([" + TOKEN_CHARACTERS + "]+)(?:[ \t]*=[ \t]*(?:([" + TOKEN_CHARACTERS + "]+)|\"([" + TOKEN_CHARACTERS + "\\\\]+)\"))?"
    );

    private PermessageDeflate() {
    }

    /**
     * Creates the handler negotiating permessage-deflate.
     * An offer with server_max_window_bits is accepted only for the full 15-bit window, the only one the JDK's zlib
     * compresses with.
     * A malformed offer, e.g. with a non-numeric client_max_window_bits, is declined (RFC 7692, section 7), so the
     * connection is upgraded without compression.
     * Offers spread over several Sec-WebSocket-Extensions headers are read as one (RFC 6455, section 9.1).
     *
     * With server_no_context_takeover configured, the server adds it to every offer, which RFC 7692 (section 7.1.1.1)
     * allows also when the client did not request it.
     *
     * @param configuration the server configuration.
     * @return the extension handler.
     */
    static WebSocketServerExtensionHandler newHandler(WebSocketServerConfiguration<?> configuration) {
        PerMessageDeflateServerExtensionHandshaker withoutWindowBits = newDeflateHandshaker(false, configuration);
        PerMessageDeflateServerExtensionHandshaker withWindowBits = newDeflateHandshaker(true, configuration);
        String fullWindow = String.valueOf(PerMessageDeflateServerExtensionHandshaker.MAX_WINDOW_SIZE);
        boolean serverNoContextTakeover = configuration.isServerNoContextTakeover();

        return new WebSocketServerExtensionHandler(
            declineMalformed(offer -> withoutWindowBits.handshakeExtension(withServerParameters(offer, serverNoContextTakeover))),
            declineMalformed(offer -> fullWindow.equals(offer.parameters().get(SERVER_MAX_WINDOW_BITS))
                ? echoingServerWindowBits(withWindowBits.handshakeExtension(withServerParameters(offer, serverNoContextTakeover)))
                : null)
        ) {
            @Override
            protected void onHttpRequestChannelRead(ChannelHandlerContext context, HttpRequest request) throws Exception {
                List<String> offers = request.headers().getAll(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS);

                if (!offers.isEmpty()) {
                    request.headers().remove(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS);

                    try {
                        String wellFormed = wellFormedOffers(String.join(", ", offers));

                        if (wellFormed != null) {
                            request.headers().set(HttpHeaderNames.SEC_WEBSOCKET_EXTENSIONS, wellFormed);
                        }
                    } catch (IllegalArgumentException exception) {
                        // The server handler answers a request that failed decoding with 400
                        request.setDecoderResult(DecoderResult.failure(exception));
                    }
                }
                super.onHttpRequestChannelRead(context, request);
            }
        };
    }

    /**
     * Netty leaves server_max_window_bits out of the response when it is 15, its maximum, but a server accepting
     * the parameter must answer with it (RFC 7692, section 7.1.2.1), or a strict client fails the handshake.
     */
    private static WebSocketServerExtension echoingServerWindowBits(WebSocketServerExtension extension) {
        if (extension == null) {
            return null;
        }

        return new WebSocketServerExtension() {
            @Override
            public int rsv() {
                return extension.rsv();
            }

            @Override
            public WebSocketExtensionEncoder newExtensionEncoder() {
                return extension.newExtensionEncoder();
            }

            @Override
            public WebSocketExtensionDecoder newExtensionDecoder() {
                return extension.newExtensionDecoder();
            }

            @Override
            public WebSocketExtensionData newReponseData() {
                WebSocketExtensionData response = extension.newReponseData();
                Map<String, String> parameters = new LinkedHashMap<>(response.parameters());
                parameters.put(SERVER_MAX_WINDOW_BITS, String.valueOf(PerMessageDeflateServerExtensionHandshaker.MAX_WINDOW_SIZE));
                return new WebSocketExtensionData(response.name(), parameters);
            }
        };
    }

    private static WebSocketExtensionData withServerParameters(WebSocketExtensionData offer, boolean serverNoContextTakeover) {
        if (!serverNoContextTakeover || offer.parameters().containsKey(SERVER_NO_CONTEXT_TAKEOVER)) {
            return offer;
        }

        Map<String, String> parameters = new LinkedHashMap<>(offer.parameters());
        parameters.put(SERVER_NO_CONTEXT_TAKEOVER, null);
        return new WebSocketExtensionData(offer.name(), parameters);
    }

    /**
     * Netty parses the parameters of an offer while negotiating, and its exception would skip the request.
     */
    private static WebSocketServerExtensionHandshaker declineMalformed(WebSocketServerExtensionHandshaker handshaker) {
        return offer -> {
            try {
                return handshaker.handshakeExtension(offer);
            } catch (RuntimeException exception) {
                return null;
            }
        };
    }

    /**
     * Keeps only the offers the server may accept, in a form Netty parses correctly.
     * Netty fails on an offer without a name, e.g. a header holding only a semicolon, before any handshaker sees it,
     * and ignores names and values that are no tokens.
     * It also keeps the last of repeated parameters, accepts a value on the no-context-takeover flags
     * and parses window bits with a sign, all of which RFC 7692 (section 7) tells the server to decline.
     *
     * @param header the joined Sec-WebSocket-Extensions header.
     * @return the offers to negotiate, or null if there is none.
     * @throws IllegalArgumentException if the header violates the grammar of RFC 6455 (section 9.1), e.g. an offer
     *                                  without a name, a name or value that is no token or an unbalanced quote.
     */
    static String wellFormedOffers(String header) {
        List<String> offers = new ArrayList<>();

        // Empty list elements are ignored like in any HTTP list (RFC 9110, section 5.6.1)
        for (String element : header.split(",", -1)) {
            String offer = trimWhitespace(element);

            if (offer.isEmpty()) {
                continue;
            }

            String negotiable = negotiableOffer(offer);

            if (negotiable != null) {
                offers.add(negotiable);
            }
        }
        return offers.isEmpty() ? null : String.join(", ", offers);
    }

    /**
     * Checks one offer and returns it without quotes and escapes, which Netty does not remove,
     * or null for an offer to decline.
     */
    private static String negotiableOffer(String offer) {
        String[] parts = offer.split(";", -1);
        String extension = trimWhitespace(parts[0]);

        if (!TOKEN.matcher(extension).matches()) {
            throw new IllegalArgumentException("Malformed extension name: " + offer);
        }

        StringBuilder negotiable = new StringBuilder(extension);
        Set<String> names = new HashSet<>();
        boolean declined = false;

        for (int i = 1; i < parts.length; i++) {
            Matcher parameter = PARAMETER.matcher(trimWhitespace(parts[i]));

            if (!parameter.matches()) {
                throw new IllegalArgumentException("Malformed extension parameter: " + parts[i]);
            }

            String name = parameter.group(1).toLowerCase(Locale.ROOT);
            String quoted = parameter.group(3);
            String value = quoted == null ? parameter.group(2) : unescape(quoted);

            // An offer to decline is still read to its end, so a malformed header is rejected
            // whatever the order of its parameters
            declined |= !names.add(name)
                || name.endsWith("_no_context_takeover") && value != null
                || name.endsWith("_max_window_bits") && (value != null || name.startsWith("server")) && !WINDOW_BITS.matcher(String.valueOf(value)).matches();

            negotiable.append("; ").append(parameter.group(1));
            if (value != null) {
                negotiable.append('=').append(value);
            }
        }
        return declined ? null : negotiable.toString();
    }

    /**
     * Removes the backslashes of a quoted value, each of which must escape a token character.
     */
    private static String unescape(String quoted) {
        StringBuilder value = new StringBuilder(quoted.length());

        for (int i = 0; i < quoted.length(); i++) {
            char character = quoted.charAt(i);

            if (character == '\\') {
                // The escaped character follows, and a backslash is no token character itself
                if (i + 1 == quoted.length() || quoted.charAt(i + 1) == '\\') {
                    throw new IllegalArgumentException("Malformed extension parameter value: " + quoted);
                }
                character = quoted.charAt(++i);
            }
            value.append(character);
        }
        return value.toString();
    }

    /**
     * Removes the spaces and tabs HTTP allows around list elements and parameters (RFC 9110, section 5.6.3).
     */
    private static String trimWhitespace(String value) {
        int start = 0;
        int end = value.length();

        while (start < end && isWhitespace(value.charAt(start))) {
            start++;
        }
        while (end > start && isWhitespace(value.charAt(end - 1))) {
            end--;
        }
        return value.substring(start, end);
    }

    private static boolean isWhitespace(char character) {
        return character == ' ' || character == '\t';
    }

    /**
     * Creates the permessage-deflate handshaker with the configured level, accepting server_no_context_takeover.
     * Frames below the compression threshold are sent uncompressed.
     *
     * @param allowServerWindowSize whether to accept server_max_window_bits.
     * @param configuration         the server configuration.
     * @return the permessage-deflate handshaker.
     */
    private static PerMessageDeflateServerExtensionHandshaker newDeflateHandshaker(
        boolean allowServerWindowSize,
        WebSocketServerConfiguration<?> configuration
    ) {
        int threshold = configuration.getCompressionThreshold();
        WebSocketExtensionFilter belowThreshold = frame -> frame.content().readableBytes() < threshold;
        WebSocketExtensionFilterProvider filters = new WebSocketExtensionFilterProvider() {
            @Override
            public WebSocketExtensionFilter encoderFilter() {
                return belowThreshold;
            }

            @Override
            public WebSocketExtensionFilter decoderFilter() {
                return WebSocketExtensionFilter.NEVER_SKIP;
            }
        };

        return new PerMessageDeflateServerExtensionHandshaker(
            configuration.getCompressionLevel(),
            allowServerWindowSize,
            PerMessageDeflateServerExtensionHandshaker.MAX_WINDOW_SIZE,
            true,
            false,
            filters,
            configuration.getMaxMessageSize()
        );
    }
}
