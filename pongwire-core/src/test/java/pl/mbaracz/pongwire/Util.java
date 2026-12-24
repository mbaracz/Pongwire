package pl.mbaracz.pongwire;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http.websocketx.WebSocket13FrameDecoder;
import io.netty.handler.codec.http.websocketx.WebSocket13FrameEncoder;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;

import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

class Util {

    private static final Queue<EmbeddedChannel> EMBEDDED_CHANNELS = new ConcurrentLinkedQueue<>();

    /**
     * Creates a channel with an id of its own, because the server keeps its sessions by channel id
     * and embedded channels share one by default.
     */
    static EmbeddedChannel newEmbeddedChannel(ChannelHandler... handlers) {
        EmbeddedChannel channel = new EmbeddedChannel(DefaultChannelId.newInstance(), handlers);
        EMBEDDED_CHANNELS.add(channel);
        return channel;
    }

    static void finishAndReleaseEmbeddedChannels() {
        EmbeddedChannel channel;

        while ((channel = EMBEDDED_CHANNELS.poll()) != null) {
            channel.finishAndReleaseAll();
        }
    }

    static FullHttpRequest createHttpRequest(String path) {
        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, path);
        HttpHeaders headers = getDefaultHeaders();
        request.headers().set(headers);
        return request;
    }

    static void performHandshake(EmbeddedChannel channel, String path) {
        FullHttpRequest request = createHttpRequest(path);
        channel.writeInbound(request);
    }

    /**
     * Creates a channel with the server's pipeline and completes the WebSocket handshake.
     */
    static <T, D> EmbeddedChannel connect(WebSocketServer<T, D> server) {
        EmbeddedChannel channel = newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        performHandshake(channel, "/");

        // Discard the 101 Switching Protocols response
        channel.releaseOutbound();

        return channel;
    }

    /**
     * Encodes the frames like a client does (masked) and writes them to the server in a single read.
     */
    static void sendFromClient(EmbeddedChannel channel, WebSocketFrame... frames) {
        EmbeddedChannel client = new EmbeddedChannel(new WebSocket13FrameEncoder(true));
        try {
            client.writeOutbound((Object[]) frames);

            List<ByteBuf> encoded = new ArrayList<>();
            ByteBuf buffer;

            while ((buffer = client.readOutbound()) != null) {
                encoded.add(buffer);
            }

            channel.writeInbound(Unpooled.wrappedBuffer(encoded.toArray(ByteBuf[]::new)));
        } finally {
            client.finishAndReleaseAll();
        }
    }

    static WebSocketFrame readFromServer(EmbeddedChannel channel) {
        return decodeNext(channel, new WebSocket13FrameDecoder(false, true, 65536));
    }

    static HttpResponse readResponseFromServer(EmbeddedChannel channel) {
        return decodeNext(channel, new HttpResponseDecoder());
    }

    /**
     * Decodes the next message written by the server, or returns null if there is none.
     * What the server wrote after it stays in the channel.
     */
    private static <T> T decodeNext(EmbeddedChannel channel, ChannelHandler decoder) {
        EmbeddedChannel client = new EmbeddedChannel(decoder);

        try {
            T message;
            ByteBuf buffer;

            while ((message = client.readInbound()) == null && (buffer = channel.readOutbound()) != null) {
                client.writeInbound(buffer);
            }

            return message;
        } finally {
            client.finishAndReleaseAll();
        }
    }

    static HttpHeaders getDefaultHeaders() {
        HttpHeaders headers = new DefaultHttpHeaders();
        headers.add(HttpHeaderNames.HOST, "localhost:8081");
        headers.add(HttpHeaderNames.UPGRADE, "websocket");
        headers.add(HttpHeaderNames.CONNECTION, "Upgrade");
        headers.add(HttpHeaderNames.SEC_WEBSOCKET_KEY, Base64.getEncoder().encodeToString("random16ByteKey!".getBytes()));
        headers.add(HttpHeaderNames.SEC_WEBSOCKET_VERSION, "13");
        return headers;
    }
}
