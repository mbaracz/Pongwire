package pl.mbaracz.pongwire;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpDecoderConfig;
import io.netty.handler.codec.http.HttpMessage;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpRequestDecoder;
import io.netty.handler.codec.http.HttpResponseEncoder;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.Utf8FrameValidator;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrameAggregator;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.SslHandshakeCompletionEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pl.mbaracz.pongwire.configuration.WebSocketServerConfiguration;

import javax.net.ssl.SSLParameters;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Channel initializer for setting up the pipeline for WebSocket server channels.
 *
 * @param <T> the type of WebSocket messages.
 * @param <D> the type of additional data associated with WebSocket sessions.
 */
class WebSocketServerChannelInitializer<T, D> extends ChannelInitializer<Channel> {

    private static final Logger LOGGER = LoggerFactory.getLogger(WebSocketServerChannelInitializer.class);

    private final WebSocketServer<T, D> webSocketServer;
    private final SslContext sslContext;
    private final SSLParameters sslParameters;
    private final AtomicInteger tlsHandshakes = new AtomicInteger();

    /**
     * Constructs a WebSocketServerChannelInitializer with the provided WebSocket server.
     *
     * @param webSocketServer the WebSocket server instance.
     */
    WebSocketServerChannelInitializer(WebSocketServer<T, D> webSocketServer) {
        this.webSocketServer = webSocketServer;
        TlsConfiguration tlsConfiguration = webSocketServer.getConfiguration().getTlsConfiguration();
        this.sslContext = ServerSslContext.create(tlsConfiguration);
        this.sslParameters = tlsConfiguration == null ? null : tlsConfiguration.sslParameters();
    }

    /**
     * Initializes the channel pipeline with the necessary handlers for WebSocket communication.
     *
     * @param channel the socket channel being initialized.
     */
    @Override
    protected void initChannel(Channel channel) {
        // Before any handler is added, so a connection past the limit costs no pipeline
        if (!webSocketServer.acquireConnection(channel)) {
            channel.close();
            return;
        }

        ChannelPipeline pipeline = channel.pipeline();

        WebSocketServerConfiguration<T> configuration = webSocketServer.getConfiguration();

        Integer lowWaterMark = configuration.getWriteBufferLowWaterMark();
        Integer highWaterMark = configuration.getWriteBufferHighWaterMark();
        if (lowWaterMark != null) {
            channel.config().setWriteBufferWaterMark(new WriteBufferWaterMark(lowWaterMark, highWaterMark));
        }

        // Closest to the transport, so it also holds back the reads requested by the handlers after it
        pipeline.addLast(new ReadGate());

        if (sslContext != null) {
            int maxConcurrentTlsHandshakes = configuration.getMaxConcurrentTlsHandshakes();

            if (!acquireTlsHandshake(maxConcurrentTlsHandshakes)) {
                channel.close();
                return;
            }

            // Registered before the engine is created, so a failing setup, which closes the connection, releases the slot
            Runnable release = maxConcurrentTlsHandshakes > 0 ? releaseTlsHandshakeOnce() : () -> {};
            channel.closeFuture().addListener(ignored -> release.run());

            SslHandler sslHandler = sslContext.newHandler(channel.alloc());
            // The server's handshake timeout runs from the accept and covers the TLS handshake too, so Netty's fixed
            // 10 seconds would only close connections early during a reconnect storm
            sslHandler.setHandshakeTimeoutMillis(0);
            if (sslParameters != null) {
                sslHandler.engine().setSSLParameters(sslParameters);
            }
            pipeline.addLast(sslHandler);

            if (maxConcurrentTlsHandshakes > 0) {
                pipeline.addLast(releaseWhenHandshakeCompletes(release));
            }
        }

        // The request line has its own limit in Netty, and long query parameters such as tokens count against it
        HttpDecoderConfig httpConfig = new HttpDecoderConfig()
            .setMaxInitialLineLength(configuration.getMaxHandshakeHeaderSize())
            .setMaxHeaderSize(configuration.getMaxHandshakeHeaderSize());

        // A separate decoder, so Netty replaces it with the WebSocket decoder as soon as the handshake starts.
        // The bytes a client sends in the same read as its upgrade request then leave the HTTP decoder as bytes
        // instead of being decoded as a broken HTTP request while the 101 response is still being written.
        // The encoder stays until the response is written.
        pipeline.addLast(new HttpRequestDecoder(httpConfig));
        pipeline.addLast(new HttpResponseEncoder());
        // An upgrade request needs no body, so a body is not allowed to take more memory than the headers
        // A rejected request is not upgraded, so the connection is closed instead of reading the rest of its body
        pipeline.addLast(new HttpObjectAggregator(configuration.getMaxHandshakeHeaderSize(), true) {
            @Override
            protected void handleOversizedMessage(ChannelHandlerContext context, HttpMessage oversized) {
                // Answered with 413 here, so the handler never sees the request and reports it to the observer
                notifyHandshakeRejected(HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE.code());
                context.writeAndFlush(HandshakeRejection.response(HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE))
                    .addListener(ChannelFutureListener.CLOSE);
            }

            @Override
            protected Object newContinueResponse(HttpMessage start, int maxContentLength, ChannelPipeline pipeline) {
                Object response = super.newContinueResponse(start, maxContentLength, pipeline);

                // A request with an Expect header is answered here too, with 413 for a body past the limit
                // or 417 for an expectation other than a continue
                if (response instanceof FullHttpResponse rejection && rejection.status().code() >= 400) {
                    notifyHandshakeRejected(rejection.status().code());
                    rejection.release();
                    return HandshakeRejection.response(rejection.status());
                }
                return response;
            }
        });

        pipeline.addLast(new FailedConnectionFilter());

        if (configuration.isCompressionEnabled()) {
            // Negotiates permessage-deflate during the handshake, then puts the compression encoder and decoder
            // in its place, so the handlers below receive decompressed frames
            pipeline.addLast(new ContinuationRsvValidator());
            pipeline.addLast(PermessageDeflate.newHandler(configuration));

            // The frame decoder lets reserved bits through once extensions are allowed, even if none was negotiated
            pipeline.addLast(new ReservedBitsValidator());
        }

        // Fails the connection with 1007 when a text message is not valid UTF-8 (RFC 6455, section 8.1).
        // It tracks the validation state across fragments, so it must see them before they are assembled.
        pipeline.addLast(new Utf8FrameValidator());

        // Assembles fragmented messages, so the handler only receives complete frames
        pipeline.addLast(new WebSocketFrameAggregator(configuration.getMaxMessageSize()) {
            @Override
            protected void handleOversizedMessage(ChannelHandlerContext context, WebSocketFrame oversized) {
                // Close with 1009 (message too big), like the frame decoder does for an oversized frame
                context.writeAndFlush(new CloseWebSocketFrame(WebSocketCloseStatus.MESSAGE_TOO_BIG))
                    .addListener(ChannelFutureListener.CLOSE);
            }
        });

        pipeline.addLast(new WebSocketServerHandler<>(webSocketServer));
    }

    /**
     * Reports a request the HTTP aggregator rejected to the observer, if any.
     * Its exceptions are only logged, so a failing observer does not keep the response from being written.
     */
    private void notifyHandshakeRejected(int status) {
        WebSocketServerObserver<T, D> observer = webSocketServer.getObserver();

        if (observer == null) {
            return;
        }

        try {
            observer.handshakeRejected(status);
        } catch (Throwable exception) {
            LOGGER.warn("WebSocket server observer failed", exception);
        }
    }

    /**
     * Counts the TLS handshake of the connection against the limit.
     * A TLS handshake costs far more CPU than the rest of the connection setup, so a reconnect storm past the limit
     * is turned away early instead of slowing down every handshake.
     *
     * @return false if the limit is reached.
     */
    private boolean acquireTlsHandshake(int maxConcurrentTlsHandshakes) {
        if (maxConcurrentTlsHandshakes == 0) {
            return true;
        }

        if (tlsHandshakes.incrementAndGet() > maxConcurrentTlsHandshakes) {
            tlsHandshakes.decrementAndGet();
            return false;
        }
        return true;
    }

    /**
     * Returns the release of one counted TLS handshake, which decrements the count the first time it runs.
     */
    private Runnable releaseTlsHandshakeOnce() {
        AtomicBoolean released = new AtomicBoolean();
        return () -> {
            if (released.compareAndSet(false, true)) {
                tlsHandshakes.decrementAndGet();
            }
        };
    }

    /**
     * Releases the counted TLS handshake once it completes or fails.
     * Added behind the TLS handler, which fires the completion event towards the handlers after it.
     */
    private static ChannelInboundHandlerAdapter releaseWhenHandshakeCompletes(Runnable release) {
        return new ChannelInboundHandlerAdapter() {
            @Override
            public void userEventTriggered(ChannelHandlerContext context, Object event) {
                context.fireUserEventTriggered(event);

                if (event instanceof SslHandshakeCompletionEvent) {
                    release.run();
                    context.pipeline().remove(this);
                }
            }
        };
    }
}
