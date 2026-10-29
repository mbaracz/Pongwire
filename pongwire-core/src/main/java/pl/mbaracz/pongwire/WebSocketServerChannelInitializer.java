package pl.mbaracz.pongwire;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.WriteBufferWaterMark;
import io.netty.handler.codec.http.HttpDecoderConfig;
import io.netty.handler.codec.http.HttpMessage;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpRequestDecoder;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseEncoder;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.Utf8FrameValidator;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrameAggregator;
import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.IdentityCipherSuiteFilter;
import io.netty.handler.ssl.JdkSslContext;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.SslHandshakeCompletionEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pl.mbaracz.pongwire.configuration.WebSocketServerConfiguration;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;

import java.io.File;
import java.security.GeneralSecurityException;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.security.interfaces.EdECKey;
import java.util.List;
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
        this.sslContext = createSslContext(tlsConfiguration);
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
            channel.closeFuture().addListener(_ -> release.run());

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
        pipeline.addLast(new HttpObjectAggregator(configuration.getMaxHandshakeHeaderSize()) {
            @Override
            protected void handleOversizedMessage(ChannelHandlerContext context, HttpMessage oversized) throws Exception {
                // Answered with 413 here, so the handler never sees the request and reports it to the observer
                notifyHandshakeRejected(HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE.code());
                super.handleOversizedMessage(context, oversized);
            }

            @Override
            protected Object newContinueResponse(HttpMessage start, int maxContentLength, ChannelPipeline pipeline) {
                Object response = super.newContinueResponse(start, maxContentLength, pipeline);

                // A request with an Expect header is answered here too, with 413 for a body past the limit
                // or 417 for an expectation other than a continue
                if (response instanceof HttpResponse rejection && rejection.status().code() >= 400) {
                    notifyHandshakeRejected(rejection.status().code());
                }
                return response;
            }
        });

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

    private static SslContext createSslContext(TlsConfiguration configuration) {
        if (configuration == null) {
            return null;
        }

        if (configuration.sslContext() != null) {
            // Netty would enable its own cipher suites and protocols, so the context's server engine says which to keep
            SSLEngine defaults = configuration.sslContext().createSSLEngine();
            defaults.setUseClientMode(false);

            return new JdkSslContext(
                configuration.sslContext(),
                false,
                List.of(defaults.getEnabledCipherSuites()),
                IdentityCipherSuiteFilter.INSTANCE,
                null,
                ClientAuth.NONE,
                defaults.getEnabledProtocols(),
                false
            );
        }

        File certificateChain = configuration.certificateChain().toFile();
        File privateKey = configuration.privateKey().toFile();
        X509Certificate[] chain;
        PrivateKey key;

        // Read once and handed to Netty as objects, so a rotation between two reads cannot pair the certificate
        // of one version with the key of another
        try {
            chain = PemFiles.certificates(certificateChain);
            key = PemFiles.privateKey(privateKey, configuration.privateKeyPassword());
        } catch (Exception exception) {
            throw new IllegalArgumentException(
                "The certificate chain " + certificateChain + " or private key " + privateKey + " cannot be read: " + exception.getMessage(),
                exception
            );
        }

        try {
            checkKeyMatchesCertificate(chain[0], key);
            return SslContextBuilder.forServer(key, chain).build();
        } catch (SSLException | RuntimeException exception) {
            throw new IllegalArgumentException(
                "Could not create the server TLS context from " + certificateChain + " and " + privateKey + ": " + exception.getMessage(),
                exception
            );
        }
    }

    /**
     * Checks that the private key belongs to the first certificate of the chain by signing with the key and verifying
     * with the certificate. Netty accepts a mismatched pair, and every TLS handshake would fail later.
     *
     * @param certificate the first certificate of the chain.
     * @param key         the private key.
     */
    private static void checkKeyMatchesCertificate(X509Certificate certificate, PrivateKey key) {
        String algorithm = signatureAlgorithm(certificate.getPublicKey());

        // shortcut: other key types are not checked, add their signature algorithm when a user needs one
        if (algorithm == null) {
            return;
        }

        try {
            byte[] nonce = new byte[32];
            new SecureRandom().nextBytes(nonce);

            Signature signer = Signature.getInstance(algorithm);
            signer.initSign(key);
            signer.update(nonce);
            byte[] signature = signer.sign();

            Signature verifier = Signature.getInstance(algorithm);
            verifier.initVerify(certificate);
            verifier.update(nonce);

            if (verifier.verify(signature)) {
                return;
            }
        } catch (GeneralSecurityException exception) {
            throw new IllegalArgumentException("The private key does not match the certificate", exception);
        }

        throw new IllegalArgumentException("The private key does not match the certificate");
    }

    /**
     * Returns the signature algorithm to check a key pair with, or null for a key type that is not checked.
     * The JDK reports both Edwards curves as EdDSA, the curve tells them apart.
     */
    static String signatureAlgorithm(PublicKey publicKey) {
        return switch (publicKey.getAlgorithm()) {
            case "RSA" -> "SHA256withRSA";
            case "EC" -> "SHA256withECDSA";
            case "Ed25519", "Ed448", "EdDSA" -> publicKey instanceof EdECKey edwardsKey ? edwardsKey.getParams().getName() : null;
            default -> null;
        };
    }

    /**
     * Reads PEM files with the parsers Netty uses, which are only available to subclasses of SslContext.
     */
    private abstract static class PemFiles extends SslContext {

        static X509Certificate[] certificates(File file) throws CertificateException {
            return toX509Certificates(file);
        }

        static PrivateKey privateKey(File file, String password) throws Exception {
            return toPrivateKey(file, password);
        }
    }
}
