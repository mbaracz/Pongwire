package pl.mbaracz.pongwire;

import io.netty.channel.ChannelPipeline;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.HttpRequestDecoder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.util.SelfSignedCertificate;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import pl.mbaracz.pongwire.handler.UpgradeResult;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageDecoder;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageEncoder;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.Security;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SslTest {

    private static final Duration CLIENT_TIMEOUT = Duration.ofSeconds(5);
    private static final long CALLBACK_TIMEOUT_SECONDS = 5;
    private static final byte[] UPGRADE_REQUEST = """
        GET / HTTP/1.1\r
        Host: localhost\r
        Upgrade: websocket\r
        Connection: Upgrade\r
        Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r
        Sec-WebSocket-Version: 13\r
        \r
        """.getBytes(StandardCharsets.US_ASCII);

    private static SelfSignedCertificate certificate;
    private static TlsConfiguration serverTlsConfiguration;
    private static SSLContext trustedClientSslContext;
    private static boolean installedBouncyCastle;

    private WebSocketServer<String, Object> server;
    private HttpClient client;
    private WebSocket webSocket;

    @BeforeAll
    static void createCertificate() throws Exception {
        if (Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) == null) {
            Security.addProvider(new BouncyCastleProvider());
            installedBouncyCastle = true;
        }

        certificate = new SelfSignedCertificate("localhost");
        serverTlsConfiguration = TlsConfiguration.forPem(
            certificate.certificate().toPath(),
            certificate.privateKey().toPath()
        );
        trustedClientSslContext = createClientSslContext(certificate);
    }

    @AfterAll
    static void deleteCertificate() {
        certificate.delete();
        if (installedBouncyCastle) {
            Security.removeProvider(BouncyCastleProvider.PROVIDER_NAME);
        }
    }

    @AfterEach
    void tearDown() {
        if (webSocket != null) {
            webSocket.abort();
        }
        if (client != null) {
            // close() would wait for a connection a failing test left open
            client.shutdownNow();
        }
        if (server != null && server.isRunning()) {
            server.stop();
        }
    }

    @Test
    void shouldExchangeMessagesAndCloseCleanlyOverWss() throws Exception {
        CountDownLatch opened = new CountDownLatch(1);
        CountDownLatch serverReceived = new CountDownLatch(1);
        CountDownLatch clientReceived = new CountDownLatch(1);
        CountDownLatch serverClosed = new CountDownLatch(1);
        CountDownLatch clientClosed = new CountDownLatch(1);
        AtomicReference<String> messageReceivedByServer = new AtomicReference<>();
        AtomicReference<String> messageReceivedByClient = new AtomicReference<>();
        AtomicReference<Throwable> clientFailure = new AtomicReference<>();

        server = newServer(serverTlsConfiguration)
            .onOpen(_ -> opened.countDown())
            .onMessage((session, message) -> {
                messageReceivedByServer.set(message);
                session.sendMessage("world");
                serverReceived.countDown();
            })
            .onClose((_, _, _) -> serverClosed.countDown())
            .listen(0);

        client = newClient(trustedClientSslContext);
        webSocket = client.newWebSocketBuilder()
            .connectTimeout(CLIENT_TIMEOUT)
            .buildAsync(serverUri(), new WebSocket.Listener() {
                private final StringBuilder text = new StringBuilder();

                @Override
                public void onOpen(WebSocket socket) {
                    socket.request(1);
                }

                @Override
                public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
                    text.append(data);
                    if (last) {
                        messageReceivedByClient.set(text.toString());
                        clientReceived.countDown();
                    }
                    socket.request(1);
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public CompletionStage<?> onClose(WebSocket socket, int statusCode, String reason) {
                    clientClosed.countDown();
                    return CompletableFuture.completedFuture(null);
                }

                @Override
                public void onError(WebSocket socket, Throwable error) {
                    clientFailure.set(error);
                    clientReceived.countDown();
                    clientClosed.countDown();
                }
            })
            .get(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        assertThat(opened.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)).as("Server onOpen callback").isTrue();

        webSocket.sendText("hello", true).get(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        assertThat(serverReceived.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)).as("Message received by server").isTrue();
        assertThat(clientReceived.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)).as("Message received by client").isTrue();
        assertThat(clientFailure).as("Client failure").hasNullValue();
        assertThat(messageReceivedByServer).hasValue("hello");
        assertThat(messageReceivedByClient).hasValue("world");

        webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        assertThat(clientClosed.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)).as("Client close callback").isTrue();
        assertThat(serverClosed.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)).as("Server close callback").isTrue();
        assertThat(server.getConnectedSessions()).as("Sessions after close").isEmpty();
    }

    @Test
    void shouldRejectUntrustedCertificateBeforeOpeningWebSocketSession() {
        AtomicBoolean opened = new AtomicBoolean();

        server = newServer(serverTlsConfiguration)
            .onOpen(_ -> opened.set(true))
            .listen(0);
        client = newClient(null);

        CompletableFuture<WebSocket> connection = client.newWebSocketBuilder()
            .connectTimeout(CLIENT_TIMEOUT)
            .buildAsync(serverUri(), new WebSocket.Listener() {});

        assertThatThrownBy(() -> connection.get(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS))
            .hasCauseInstanceOf(SSLHandshakeException.class);
        assertThat(opened).as("Server onOpen callback").isFalse();
        assertThat(server.getConnectedSessions()).as("Sessions after failed TLS handshake").isEmpty();
    }

    @Test
    void shouldPassClientCertificateToUpgradeHandlerWhenContextRequiresClientAuthentication() throws Exception {
        SelfSignedCertificate clientCertificate = new SelfSignedCertificate("client");
        try {
            AtomicReference<String> clientSubject = new AtomicReference<>();
            server = newServer(TlsConfiguration.forSslContext(createSslContext(certificate, clientCertificate), requireClientAuth()))
                .onUpgrade((request, _) -> {
                    try {
                        X509Certificate peer = (X509Certificate) request.getSslSession().getPeerCertificates()[0];
                        clientSubject.set(peer.getSubjectX500Principal().getName());
                    } catch (SSLPeerUnverifiedException exception) {
                        clientSubject.set("unverified");
                    }
                    return UpgradeResult.accept(null);
                })
                .listen(0);

            client = newClient(createClientSslContext(certificate, clientCertificate));
            webSocket = client.newWebSocketBuilder()
                .connectTimeout(CLIENT_TIMEOUT)
                .buildAsync(serverUri(), new WebSocket.Listener() {})
                .get(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            assertThat(clientSubject).as("Client certificate subject").hasValue("CN=client");
        } finally {
            clientCertificate.delete();
        }
    }

    @Test
    void shouldRejectClientWithoutCertificateWhenContextRequiresClientAuthentication() throws Exception {
        server = newServer(TlsConfiguration.forSslContext(createSslContext(certificate, certificate), requireClientAuth())).listen(0);
        client = newClient(trustedClientSslContext);

        CompletableFuture<WebSocket> connection = client.newWebSocketBuilder()
            .connectTimeout(CLIENT_TIMEOUT)
            .buildAsync(serverUri(), new WebSocket.Listener() {});

        assertThatThrownBy(() -> connection.get(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
        assertThat(server.getConnectedSessions()).as("Sessions").isEmpty();
    }

    @Test
    void shouldCloseConnectionsPastConcurrentTlsHandshakeLimit() throws Exception {
        server = newServer(serverTlsConfiguration)
            .configure(configurer -> configurer.setMaxConcurrentTlsHandshakes(1))
            .listen(0);

        // Clients that send no ClientHello keep their TLS handshake in progress. The event loops accept the
        // connections in either order, so one of them takes the slot and the other one is closed.
        try (Socket first = new Socket("127.0.0.1", server.getLocalAddress().getPort());
             Socket second = new Socket("127.0.0.1", server.getLocalAddress().getPort())) {
            int closed = 0;

            for (Socket socket : List.of(first, second)) {
                socket.setSoTimeout(2000);
                try {
                    if (socket.getInputStream().read() == -1) {
                        closed++;
                    }
                } catch (SocketTimeoutException exception) {
                    // The pending handshake stays open
                }
            }

            assertThat(closed).as("Exactly one connection should be past the limit").isEqualTo(1);
        }
    }

    @Test
    void shouldKeepProtocolsOfSuppliedContextWhenNoParametersAreGiven() throws Exception {
        SSLContext restricted = wrapEngines(createSslContext(certificate, certificate), engine -> {
            engine.setEnabledProtocols(new String[] {"TLSv1.2"});
            return engine;
        });
        server = newServer(TlsConfiguration.forSslContext(restricted));

        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        assertThat(channel.pipeline().get(SslHandler.class).engine().getEnabledProtocols())
            .as("Enabled protocols of the server engine")
            .containsExactly("TLSv1.2");
    }

    @Test
    void shouldReleaseHandshakeSlotWhenTlsSetupFails() throws Exception {
        AtomicBoolean failNext = new AtomicBoolean();
        SSLContext flaky = wrapEngines(createSslContext(certificate, certificate), engine -> {
            if (failNext.getAndSet(false)) {
                throw new IllegalStateException("engine creation failed");
            }
            return engine;
        });
        server = newServer(TlsConfiguration.forSslContext(flaky))
            .configure(configurer -> configurer.setMaxConcurrentTlsHandshakes(1));
        WebSocketServerChannelInitializer<String, Object> initializer = new WebSocketServerChannelInitializer<>(server);

        // The initializer closes the first connection when its engine cannot be created
        failNext.set(true);
        EmbeddedChannel failed = Util.newEmbeddedChannel(initializer);
        EmbeddedChannel next = Util.newEmbeddedChannel(initializer);

        assertThat(failed.isOpen()).as("Connection with the failing setup").isFalse();
        assertThat(next.isOpen()).as("Next connection should get the released slot").isTrue();
        assertThat(next.pipeline().get(SslHandler.class)).as("TLS handler of the next connection").isNotNull();
    }

    /**
     * Wraps the context so every engine it creates passes through the customizer, e.g. to restrict it like
     * security properties would, or to fail its creation.
     */
    private static SSLContext wrapEngines(SSLContext delegate, UnaryOperator<SSLEngine> customizer) {
        return new SSLContext(new SSLContextSpi() {
            @Override
            protected void engineInit(KeyManager[] keyManagers, TrustManager[] trustManagers, SecureRandom random) {
            }

            @Override
            protected SSLSocketFactory engineGetSocketFactory() {
                return delegate.getSocketFactory();
            }

            @Override
            protected SSLServerSocketFactory engineGetServerSocketFactory() {
                return delegate.getServerSocketFactory();
            }

            @Override
            protected SSLEngine engineCreateSSLEngine() {
                return customizer.apply(delegate.createSSLEngine());
            }

            @Override
            protected SSLEngine engineCreateSSLEngine(String host, int port) {
                return customizer.apply(delegate.createSSLEngine(host, port));
            }

            @Override
            protected SSLSessionContext engineGetServerSessionContext() {
                return delegate.getServerSessionContext();
            }

            @Override
            protected SSLSessionContext engineGetClientSessionContext() {
                return delegate.getClientSessionContext();
            }
        }, delegate.getProvider(), delegate.getProtocol()) {
        };
    }

    @Test
    void shouldAnswerUpgradeBeforeClosingWith1002WhenUnmaskedFrameIsSentInSameRecordAsUpgradeRequest() throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        server = newServer(serverTlsConfiguration)
            .onOpen(_ -> events.add("open"))
            .onError((_, failure) -> events.add("error " + failure.getClass().getSimpleName()))
            .onClose((_, _, code) -> events.add("close " + code))
            .listen(0);

        try (SSLSocket socket = connectSocket()) {
            write(socket, UPGRADE_REQUEST, new byte[]{(byte) 0x81, 0x02, 'h', 'i'});

            assertThat(readResponseStatusLine(socket)).as("Response").isEqualTo("HTTP/1.1 101 Switching Protocols");
            assertThat(readCloseCode(socket)).as("Close code").isEqualTo(1002);
            assertThat(isClosedByServer(socket)).as("Connection closed by the server").isTrue();
        }

        assertThat(events).as("Callbacks").containsExactly("error CorruptedWebSocketFrameException");
    }

    @Test
    void shouldReportErrorBeforeCloseWhenInvalidUtf8IsSentInSameRecordAsUpgradeRequest() throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        CountDownLatch closed = new CountDownLatch(1);
        server = newServer(serverTlsConfiguration)
            .onOpen(_ -> events.add("open"))
            .onError((_, failure) -> events.add("error " + failure.getClass().getSimpleName()))
            .onClose((_, _, code) -> {
                events.add("close " + code);
                closed.countDown();
            })
            .listen(0);

        try (SSLSocket socket = connectSocket()) {
            // A masked text frame with a zero masking key, whose payload is not UTF-8
            write(socket, UPGRADE_REQUEST, new byte[]{(byte) 0x81, (byte) 0x81, 0, 0, 0, 0, (byte) 0xff});

            assertThat(readResponseStatusLine(socket)).as("Response").isEqualTo("HTTP/1.1 101 Switching Protocols");
            assertThat(readCloseCode(socket)).as("Close code").isEqualTo(1007);
            assertThat(isClosedByServer(socket)).as("Connection closed by the server").isTrue();
        }

        assertThat(closed.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)).as("Server close callback").isTrue();
        assertThat(events).as("Callbacks").containsExactly("open", "error CorruptedWebSocketFrameException", "close 1007");
    }

    @Test
    void shouldCloseConnectionAfterCloseTimeoutWhenClientDoesNotAnswerCloseFrame() throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        CountDownLatch closed = new CountDownLatch(1);
        server = newServer(serverTlsConfiguration)
            .configure(configurer -> configurer.setCloseTimeout(Duration.ofMillis(200)))
            .onOpen(session -> session.close(1000, "bye"))
            .onClose((_, _, code) -> {
                events.add("close " + code);
                closed.countDown();
            })
            .listen(0);

        try (SSLSocket socket = connectSocket()) {
            // The close timeout starts after the request, so it cannot have elapsed earlier
            long start = System.nanoTime();
            write(socket, UPGRADE_REQUEST);

            assertThat(readResponseStatusLine(socket)).as("Response").isEqualTo("HTTP/1.1 101 Switching Protocols");
            assertThat(readCloseCode(socket)).as("Close code").isEqualTo(1000);
            assertThat(isClosedByServer(socket)).as("Connection closed by the server").isTrue();
            assertThat(Duration.ofNanos(System.nanoTime() - start)).as("Time until the connection is closed")
                .isGreaterThanOrEqualTo(Duration.ofMillis(200));
        }

        assertThat(closed.await(CALLBACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)).as("Server close callback").isTrue();
        assertThat(events).as("Callbacks").containsExactly("close 1000");
    }

    @Test
    void shouldNotInstallSslHandlerWhenSslIsDisabled() {
        server = newServer(null);

        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        assertThat(channel.pipeline().context(SslHandler.class)).isNull();
        assertThat(channel.pipeline().context(HttpRequestDecoder.class)).isNotNull();
    }

    @Test
    void shouldInstallSslHandlerBeforeHttpCodecWhenSslIsEnabled() {
        server = newServer(serverTlsConfiguration);

        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));
        ChannelPipeline pipeline = channel.pipeline();
        String sslHandler = pipeline.context(SslHandler.class).name();
        String httpCodec = pipeline.context(HttpRequestDecoder.class).name();
        List<String> handlerNames = pipeline.names();

        assertThat(handlerNames.indexOf(sslHandler)).isLessThan(handlerNames.indexOf(httpCodec));
    }

    private WebSocketServer<String, Object> newServer(TlsConfiguration tlsConfiguration) {
        return new WebSocketServer<String, Object>()
            .configure(configurer -> configurer
                .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
                .setMessageEncoder(PlainTextMessageEncoder.INSTANCE)
                .setTlsConfiguration(tlsConfiguration)
            );
    }

    private HttpClient newClient(SSLContext sslContext) {
        HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(CLIENT_TIMEOUT);
        if (sslContext != null) {
            builder.sslContext(sslContext);
        }
        return builder.build();
    }

    private URI serverUri() {
        return URI.create("wss://localhost:" + server.getLocalAddress().getPort() + "/");
    }

    private SSLSocket connectSocket() throws IOException {
        SSLSocket socket = (SSLSocket) trustedClientSslContext.getSocketFactory()
            .createSocket("localhost", server.getLocalAddress().getPort());
        socket.setSoTimeout((int) CLIENT_TIMEOUT.toMillis());
        socket.startHandshake();
        return socket;
    }

    /**
     * Writes the parts with one call, so they leave in one TLS record and reach the server in one read.
     */
    private static void write(SSLSocket socket, byte[]... parts) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            bytes.writeBytes(part);
        }
        socket.getOutputStream().write(bytes.toByteArray());
        socket.getOutputStream().flush();
    }

    /**
     * Reads the response up to the end of its headers and returns the status line.
     */
    private static String readResponseStatusLine(SSLSocket socket) throws IOException {
        StringBuilder response = new StringBuilder();
        while (response.indexOf("\r\n\r\n") < 0) {
            int next = socket.getInputStream().read();
            if (next < 0) {
                break;
            }
            response.append((char) next);
        }
        return response.substring(0, Math.max(response.indexOf("\r\n"), 0));
    }

    /**
     * Reads one frame, which must be a Close frame, and returns its status code.
     */
    private static int readCloseCode(SSLSocket socket) throws IOException {
        DataInputStream input = new DataInputStream(socket.getInputStream());
        assertThat(input.readUnsignedByte()).as("Final Close frame").isEqualTo(0x88);
        byte[] payload = input.readNBytes(input.readUnsignedByte());
        return (payload[0] & 0xff) << 8 | payload[1] & 0xff;
    }

    private static boolean isClosedByServer(SSLSocket socket) throws IOException {
        try {
            return socket.getInputStream().read() < 0;
        } catch (SocketTimeoutException exception) {
            return false;
        } catch (SSLException | EOFException exception) {
            // Closed without a TLS close alert
            return true;
        }
    }

    private static SSLContext createClientSslContext(SelfSignedCertificate trustedCertificate) throws Exception {
        return createSslContext(null, trustedCertificate);
    }

    private static SSLContext createClientSslContext(
        SelfSignedCertificate trustedCertificate,
        SelfSignedCertificate clientCertificate
    ) throws Exception {
        return createSslContext(clientCertificate, trustedCertificate);
    }

    private static SSLParameters requireClientAuth() {
        SSLParameters parameters = new SSLParameters();
        parameters.setNeedClientAuth(true);
        return parameters;
    }

    /**
     * Creates a context that authenticates with its own certificate, if given, and trusts the other one.
     */
    private static SSLContext createSslContext(
        SelfSignedCertificate ownCertificate,
        SelfSignedCertificate trustedCertificate
    ) throws Exception {
        KeyManagerFactory keyManagerFactory = null;
        if (ownCertificate != null) {
            KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
            keyStore.load(null, null);
            keyStore.setKeyEntry("own", ownCertificate.key(), new char[0], new Certificate[]{ownCertificate.cert()});
            keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            keyManagerFactory.init(keyStore, new char[0]);
        }

        KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
        trustStore.load(null, null);
        trustStore.setCertificateEntry("server", trustedCertificate.cert());

        TrustManagerFactory trustManagerFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustManagerFactory.init(trustStore);

        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keyManagerFactory == null ? null : keyManagerFactory.getKeyManagers(), trustManagerFactory.getTrustManagers(), null);
        return context;
    }
}
