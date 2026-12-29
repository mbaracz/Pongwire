package pl.mbaracz.pongwire;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelId;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import io.netty.util.concurrent.EventExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pl.mbaracz.pongwire.configuration.WebSocketServerConfiguration;
import pl.mbaracz.pongwire.configuration.WebSocketServerConfigurer;
import pl.mbaracz.pongwire.handler.CloseHandler;
import pl.mbaracz.pongwire.handler.ErrorHandler;
import pl.mbaracz.pongwire.handler.MessageHandler;
import pl.mbaracz.pongwire.handler.OpenHandler;
import pl.mbaracz.pongwire.handler.UpgradeHandler;
import pl.mbaracz.pongwire.handler.WritabilityHandler;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * WebSocketServer represents a WebSocket server that listens for incoming WebSocket connections.
 * It allows configuring message, lifecycle, error, and upgrade handlers.
 *
 * @param <T> Type of messages to be handled by the server
 * @param <D> Type of additional data associated with the session
 */
public class WebSocketServer<T, D> {

    private static final Logger LOGGER = LoggerFactory.getLogger(WebSocketServer.class);

    // Upper bound for closing client connections and for event loop termination in stop()
    private static final long SHUTDOWN_TIMEOUT_SECONDS = 10;

    private final String path;
    private OpenHandler<T, D> openHandler;
    private UpgradeHandler<D> upgradeHandler;
    private CloseHandler<T, D> closeHandler;
    private MessageHandler<T, D> messageHandler;
    private ErrorHandler<T, D> errorHandler;
    private WritabilityHandler<T, D> writabilityHandler;
    private WebSocketServerObserver<T, D> observer;

    // Guards listen() and stop() without blocking session registry operations,
    // so stopping the server never waits on a lock held by session callbacks.
    private final Object lifecycleLock = new Object();
    private volatile State state = State.STOPPED;
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    // Event loops of a stopped run that did not terminate in time, their channels still use the registries
    private List<EventLoopGroup> retiredGroups = List.of();
    private volatile Channel serverChannel;

    private volatile WebSocketServerConfiguration<T> configuration = WebSocketServerConfiguration.<T>builder().build();
    private final SessionRegistry<T, D> sessionRegistry = new SessionRegistry<>();
    private final ServerTopics<T, D> topics = new ServerTopics<>(this, sessionRegistry);
    private final AtomicInteger connections = new AtomicInteger();
    private final Map<InetAddress, Integer> connectionsByAddress = new ConcurrentHashMap<>();

    private enum State {
        STOPPED,
        RUNNING,
        STOPPING
    }

    /**
     * Default constructor initializing the WebSocket server with the root path.
     */
    public WebSocketServer() {
        this("/");
    }

    /**
     * Constructor initializing the WebSocket server with a specified path.
     *
     * @param path The path for the WebSocket server
     * @throws IllegalArgumentException If the path is null, does not start with {@code /}, or contains a query or fragment
     */
    public WebSocketServer(String path) {
        if (path == null || !path.startsWith("/") || path.contains("?") || path.contains("#")) {
            throw new IllegalArgumentException(
                "WebSocket path must start with '/' and must not contain query or fragment"
            );
        }
        this.path = path;
    }

    /**
     * Configures the WebSocket server using the provided configurer.
     * The configurer gets a builder with the current settings, and the server keeps the configuration built from it.
     *
     * @param configurer Configurer for WebSocket server
     * @return The WebSocket server instance for method chaining
     * @throws IllegalStateException If the server is running or stopping
     */
    public WebSocketServer<T, D> configure(WebSocketServerConfigurer<T> configurer) {
        synchronized (lifecycleLock) {
            ensureConfigurable();

            WebSocketServerConfiguration.Builder<T> builder = configuration.toBuilder();
            configurer.configure(builder);
            configuration = builder.build();
        }
        return this;
    }

    /**
     * Sets the message handler for processing incoming messages.
     *
     * @param handler Message handler to be set
     * @return The WebSocket server instance for method chaining
     * @throws IllegalStateException If the server is running or stopping
     */
    public WebSocketServer<T, D> onMessage(MessageHandler<T, D> handler) {
        synchronized (lifecycleLock) {
            ensureConfigurable();
            this.messageHandler = handler;
        }
        return this;
    }

    /**
     * Sets the application handler for errors reported by WebSocket connections.
     * The handler is invoked on the connection's event loop and should not block.
     * Its exceptions are logged and do not affect the connection or its configured close policy.
     *
     * @param handler Error handler to be set
     * @return The WebSocket server instance for method chaining
     * @throws IllegalStateException If the server is running or stopping
     */
    public WebSocketServer<T, D> onError(ErrorHandler<T, D> handler) {
        synchronized (lifecycleLock) {
            ensureConfigurable();
            this.errorHandler = handler;
        }
        return this;
    }

    /**
     * Sets the close handler for handling WebSocket session closure.
     *
     * @param handler Close handler to be set
     * @return The WebSocket server instance for method chaining
     * @throws IllegalStateException If the server is running or stopping
     */
    public WebSocketServer<T, D> onClose(CloseHandler<T, D> handler) {
        synchronized (lifecycleLock) {
            ensureConfigurable();
            this.closeHandler = handler;
        }
        return this;
    }

    /**
     * Sets the open handler for handling new WebSocket connections.
     *
     * @param handler Open handler to be set
     * @return The WebSocket server instance for method chaining
     * @throws IllegalStateException If the server is running or stopping
     */
    public WebSocketServer<T, D> onOpen(OpenHandler<T, D> handler) {
        synchronized (lifecycleLock) {
            ensureConfigurable();
            this.openHandler = handler;
        }
        return this;
    }

    /**
     * Sets the upgrade handler for handling WebSocket protocol upgrade requests.
     *
     * @param handler Upgrade handler to be set
     * @return The WebSocket server instance for method chaining
     * @throws IllegalStateException If the server is running or stopping
     */
    public WebSocketServer<T, D> onUpgrade(UpgradeHandler<D> handler) {
        synchronized (lifecycleLock) {
            ensureConfigurable();
            this.upgradeHandler = handler;
        }
        return this;
    }

    /**
     * Sets the handler for changes of WebSocket session writability.
     * Without a callback executor the handler runs on the connection's event loop and should not block.
     *
     * @param handler Writability handler to be set
     * @return The WebSocket server instance for method chaining
     * @throws IllegalStateException If the server is running or stopping
     */
    public WebSocketServer<T, D> onWritabilityChanged(WritabilityHandler<T, D> handler) {
        synchronized (lifecycleLock) {
            ensureConfigurable();
            this.writabilityHandler = handler;
        }
        return this;
    }

    /**
     * Sets the topic broker transporting published messages, an in-memory broker by default.
     *
     * @param topicBroker Topic broker to be used
     * @return The WebSocket server instance for method chaining
     * @throws IllegalStateException If the server is running or stopping
     */
    public WebSocketServer<T, D> topicBroker(TopicBroker<T> topicBroker) {
        Objects.requireNonNull(topicBroker, "Topic broker must not be null!");

        synchronized (lifecycleLock) {
            ensureConfigurable();
            topics.setTopicBroker(topicBroker);
        }
        return this;
    }

    /**
     * Sets the observer notified about sessions, messages and exceptions, e.g. to record metrics.
     * The observer is invoked on the connection's event loop and should not block.
     *
     * @param observer Observer to be set
     * @return The WebSocket server instance for method chaining
     * @throws IllegalStateException If the server is running or stopping
     */
    public WebSocketServer<T, D> observer(WebSocketServerObserver<T, D> observer) {
        synchronized (lifecycleLock) {
            ensureConfigurable();
            this.observer = observer;
        }
        return this;
    }

    private void ensureConfigurable() {
        if (state != State.STOPPED) {
            throw new IllegalStateException("Server cannot be reconfigured while running or stopping!");
        }
    }

    /**
     * Subscribes a WebSocket session to a given topic.
     *
     * @param session The WebSocket session to subscribe.
     * @param topic   The topic to subscribe the session to.
     * @return A stage completed when any required broker subscription has completed, or failed with an
     * IllegalStateException if the session is no longer connected, e.g. when onMessage runs on the callback executor
     * after the client disconnected
     */
    public CompletionStage<Void> subscribe(WebSocketSession<T, D> session, String topic) {
        return topics.subscribe(session, topic);
    }

    /**
     * Checks if a WebSocket session is subscribed to a given topic.
     *
     * @param session The WebSocket session to check.
     * @param topic   The topic to check the subscription for.
     * @return true if the session is subscribed to the topic, false otherwise.
     */
    public boolean isSubscribed(WebSocketSession<T, D> session, String topic) {
        return topics.isSubscribed(session, topic);
    }

    /**
     * Unsubscribes a WebSocket session from a given topic.
     *
     * @param session The WebSocket session to unsubscribe.
     * @param topic   The topic to unsubscribe the session from.
     * @return A stage completed when any required broker unsubscription has completed
     */
    public CompletionStage<Void> unsubscribe(WebSocketSession<T, D> session, String topic) {
        return topics.unsubscribe(session, topic);
    }

    /**
     * Unsubscribes all WebSocket sessions from all topics.
     *
     * @return A stage completed when all broker unsubscriptions have completed
     */
    public CompletionStage<Void> unsubscribeAllTopics() {
        return topics.unsubscribeAllTopics();
    }

    /**
     * Publishes a message to all WebSocket sessions subscribed to a given topic.
     *
     * @param topic   The topic to which the message will be published.
     * @param message The message to be published, not null. It is encoded when the broker delivers it, which may be
     *                after the returned stage completes, so it must not be changed until every delivery is done.
     * @return A stage completed when the broker has accepted the message, or failed when the message cannot be
     * encoded. The operations of one topic reach the broker one at a time, and each fails after the broker
     * operation timeout.
     */
    public CompletionStage<Void> publish(String topic, T message) {
        return topics.publish(topic, message);
    }

    /**
     * Retrieves a snapshot of all the topics to which WebSocket sessions are subscribed.
     * The returned set is unmodifiable and does not change when sessions subscribe or unsubscribe later.
     *
     * @return A set of topics
     */
    public Set<String> getTopics() {
        return topics.getTopics();
    }

    /**
     * Starts the WebSocket server and listens for incoming connections on the specified port.
     * Returns once the server is bound to the port.
     *
     * @param port Port number to listen on
     * @return The WebSocket server instance for method chaining
     * @throws IllegalStateException    If the server is already running or still stopping, the event loops of the
     *                                  previous run have not terminated, message encoder/decoder
     *                                  was not provided or the server could not be bound to the port
     * @throws IllegalArgumentException If the port is outside the valid range, or the TLS certificate chain or private key
     *                                  cannot be read or do not match. Each call reads the files again, so a restart
     *                                  uses rotated certificates.
     */
    public WebSocketServer<T, D> listen(int port) throws IllegalStateException {
        synchronized (lifecycleLock) {
            if (state == State.RUNNING && serverChannel == null) {
                throw new IllegalStateException("WebSocket server channel closed unexpectedly, call stop() before starting it again!");
            }
            if (state == State.RUNNING) {
                throw new IllegalStateException("WebSocket server is already running at " + serverChannel.localAddress() + "!");
            }
            if (state == State.STOPPING) {
                throw new IllegalStateException("WebSocket server is still stopping, cannot start it yet!");
            }
            if (configuration.getMessageDecoder() == null) {
                throw new IllegalStateException("Message decoder is not provided, cannot start the server!");
            }
            if (configuration.getMessageEncoder() == null) {
                throw new IllegalStateException("Message encoder is not provided, cannot start the server!");
            }
            if (retiredGroups.stream().anyMatch(group -> !group.isTerminated())) {
                throw new IllegalStateException("Event loops of the previous run are still terminating, a callback may be blocking them!");
            }

            // Reads the TLS files before any event loop is created, so invalid files fail fast
            WebSocketServerChannelInitializer<T, D> initializer = new WebSocketServerChannelInitializer<>(this);
            EventLoopGroup boss = null;
            EventLoopGroup worker = null;
            boolean started = false;

            try {
                boss = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
                worker = new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());

                ChannelFuture bindFuture = new ServerBootstrap()
                    .group(boss, worker)
                    .channel(NioServerSocketChannel.class)
                    .childHandler(initializer)
                    .bind(port)
                    .awaitUninterruptibly();

                if (!bindFuture.isSuccess()) {
                    throw new IllegalStateException("Failed to start WebSocket server on port " + port, bindFuture.cause());
                }

                bossGroup = boss;
                workerGroup = worker;
                serverChannel = bindFuture.channel();
                sessionRegistry.startAccepting();
                state = State.RUNNING;
                started = true;
            } finally {
                // Release the event loops of a failed startup, also when it fails before the bind result,
                // e.g. bind(int) throwing for an invalid port
                if (!started) {
                    shutdownGracefully(boss, worker);
                }
            }

            Channel channel = serverChannel;

            channel.closeFuture().addListener(ignored -> {
                synchronized (lifecycleLock) {
                    if (serverChannel == channel) {
                        serverChannel = null;

                        if (state == State.RUNNING) {
                            LOGGER.warn("WebSocket server channel closed unexpectedly, call stop() to release the server's resources");
                        }
                    }
                }
            });

            LOGGER.info("Started WebSocket server at {}", formatStartupAddress((InetSocketAddress) channel.localAddress()));

            return this;
        }
    }

    /**
     * Stops the WebSocket server gracefully.
     * Closes the server channel, sends a going away close frame to every connected session and closes its connection,
     * then shuts down the event loop groups and waits for them to terminate and for the pending topic broker
     * operations, each for a limited time. Also releases a server whose channel closed unexpectedly.
     * With a callback executor, onClose callbacks may run after this method returns, so shut the executor down
     * gracefully afterwards.
     *
     * @throws IllegalStateException If the server is not running or the method is called from one of the server's
     *                               event loop threads, where waiting for the shutdown would block forever
     */
    public void stop() {
        Channel channel;
        EventLoopGroup boss;
        EventLoopGroup worker;

        synchronized (lifecycleLock) {
            if (state != State.RUNNING) {
                throw new IllegalStateException("Server is not running!");
            }
            if (isEventLoopThread(bossGroup, workerGroup)) {
                throw new IllegalStateException("Server cannot be stopped from its own event loop thread!");
            }
            LOGGER.info("Stopping WebSocket server...");

            // STOPPING keeps listen() out until the resources below are released
            state = State.STOPPING;
            channel = serverChannel;
            boss = bossGroup;
            worker = workerGroup;
        }

        // Wait outside the lock, because the server channel close listener
        // runs on the boss event loop and needs the lock to complete.
        // The channel is null if it was closed without calling stop().
        try {
            if (channel != null) {
                channel.close().awaitUninterruptibly();
            }
            closeSessions();
        } finally {
            // Release the event loops and leave STOPPING even if closing the connections failed
            try {
                if (!shutdownGracefully(boss, worker)) {
                    retiredGroups = List.of(boss, worker);
                }
                topics.settleBrokerState();
            } finally {
                synchronized (lifecycleLock) {
                    serverChannel = null;
                    bossGroup = null;
                    workerGroup = null;
                    state = State.STOPPED;
                }
            }
        }

        LOGGER.info("Server stopped!");
    }

    /**
     * Sends a going away close frame to every connected session and waits until the clients
     * answer it or the close timeout elapses, then closes the connections that are still open.
     */
    private void closeSessions() {
        List<ChannelFuture> closeFutures = new ArrayList<>();
        Duration closeTimeout = configuration.getCloseTimeout();

        // A handshake completing from now on is refused, so no session misses the close frame
        for (WebSocketSession<T, D> session : sessionRegistry.stopAccepting()) {
            Channel channel = session.getChannelContext().channel();
            CloseWebSocketFrame closeFrame = new CloseWebSocketFrame(WebSocketCloseStatus.ENDPOINT_UNAVAILABLE);

            closeFutures.add(ConnectionClosing.start(channel, closeFrame, closeTimeout));
        }

        // Elapsed time is compared instead of a deadline, which could overflow for a very long close timeout
        long start = System.nanoTime();

        for (ChannelFuture closeFuture : closeFutures) {
            Channel channel = closeFuture.channel();
            long remaining = Math.max(0, closeTimeout.toNanos() - (System.nanoTime() - start));

            // The answer of a client served by the calling thread could only be read after stop() returns
            if (channel.eventLoop().inEventLoop() || !closeFuture.awaitUninterruptibly(remaining, TimeUnit.NANOSECONDS)) {
                channel.close();
            }
        }
    }

    /**
     * Shuts down the event loop groups and waits for them to terminate, skipping groups that were not created.
     * No quiet period is needed, sessions are already closed and the shutdown closes any remaining connections.
     *
     * @return false if a group did not terminate within the timeout.
     */
    private static boolean shutdownGracefully(EventLoopGroup... groups) {
        boolean terminated = true;

        for (EventLoopGroup group : groups) {
            if (group != null) {
                group.shutdownGracefully(0, SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
        }

        for (EventLoopGroup group : groups) {
            // A callback blocking an event loop would otherwise keep stop() waiting forever
            if (group != null && !group.terminationFuture().awaitUninterruptibly(SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                LOGGER.warn("Event loops did not terminate within {} seconds, a callback may be blocking them", SHUTDOWN_TIMEOUT_SECONDS);
                terminated = false;
            }
        }
        return terminated;
    }

    private static boolean isEventLoopThread(EventLoopGroup... groups) {
        for (EventLoopGroup group : groups) {
            for (EventExecutor executor : group) {
                if (executor.inEventLoop()) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Broadcasts a message to all connected WebSocket sessions.
     * While the server is stopping, e.g. from onClose, it is sent to the sessions that are still open.
     *
     * @param message The message to be broadcast
     * @throws IllegalStateException If the server is stopped
     * @throws NullPointerException  If the message is null
     * @throws RuntimeException      If the encoder fails, then no session receives the message
     */
    public void broadcast(T message) {
        if (state == State.STOPPED) {
            throw new IllegalStateException("Server is not running, cannot broadcast!");
        }

        byte[] payload = encode(Objects.requireNonNull(message, "Message must not be null!"));
        sessionRegistry.snapshot().forEach(session -> session.sendEncoded(payload));
    }

    /**
     * Returns a snapshot of all currently connected WebSocket sessions.
     * The returned collection is unmodifiable and does not change when sessions connect or disconnect later,
     * but the sessions in it are the live session objects.
     *
     * @return A collection of connected WebSocket sessions
     */
    public Collection<WebSocketSession<T, D>> getConnectedSessions() {
        return sessionRegistry.snapshot();
    }

    /**
     * Returns the number of connected WebSocket sessions without copying them like {@link #getConnectedSessions()}.
     *
     * @return The number of connected sessions
     */
    public int getSessionCount() {
        return sessionRegistry.size();
    }

    /**
     * Checks if the WebSocket server is currently running.
     * Returns false once the server channel has closed, even if stop() was not called yet.
     * Call stop() in that case too, to release the event loops and close the remaining sessions.
     *
     * @return True if the server is running, false otherwise
     */
    public boolean isRunning() {
        return state == State.RUNNING && serverChannel != null;
    }

    /**
     * Returns the address the server is currently bound to. In particular, this exposes the port selected by the
     * operating system when the server was started with {@code listen(0)}.
     *
     * @return The bound local address, or null before the server starts and after its channel closes
     */
    public InetSocketAddress getLocalAddress() {
        Channel channel = serverChannel;
        return channel == null ? null : (InetSocketAddress) channel.localAddress();
    }

    String formatStartupAddress(InetSocketAddress localAddress) {
        String scheme = configuration.getTlsConfiguration() == null ? "ws" : "wss";
        String host = localAddress.getHostString();
        if (host.indexOf(':') >= 0 && !host.startsWith("[")) {
            host = '[' + host + ']';
        }
        return scheme + "://" + host + ':' + localAddress.getPort() + path;
    }

    /**
     * Retrieves a WebSocket session by its channel ID.
     *
     * @param id The channel ID of the session to retrieve
     * @return The WebSocket session associated with the given channel ID, or null if no session exists for the ID
     */
    WebSocketSession<T, D> getSessionByChannelId(ChannelId id) {
        return sessionRegistry.get(id);
    }

    /**
     * Counts a newly accepted connection against the connection limits until it closes.
     *
     * @param channel the accepted channel.
     * @return false if a limit is reached, then the connection is not counted.
     */
    boolean acquireConnection(Channel channel) {
        int max = configuration.getMaxConnections();
        int maxPerAddress = configuration.getMaxConnectionsPerAddress();

        if (connections.incrementAndGet() > max && max > 0) {
            connections.decrementAndGet();
            return false;
        }

        InetAddress address = maxPerAddress > 0 && channel.remoteAddress() instanceof InetSocketAddress socketAddress
            ? socketAddress.getAddress()
            : null;
        AtomicBoolean accepted = new AtomicBoolean(true);

        if (address != null) {
            connectionsByAddress.compute(address, (ignored, count) -> {
                int current = count == null ? 0 : count;
                accepted.set(current < maxPerAddress);
                return accepted.get() ? current + 1 : count;
            });
        }

        if (!accepted.get()) {
            connections.decrementAndGet();
            return false;
        }

        channel.closeFuture().addListener(ignored -> {
            connections.decrementAndGet();
            if (address != null) {
                connectionsByAddress.computeIfPresent(address, (key, count) -> count == 1 ? null : count - 1);
            }
        });
        return true;
    }

    /**
     * Removes a WebSocket session associated with the given channel ID
     * and unsubscribes it from all topics.
     *
     * @param id The channel ID of the session to remove
     */
    void removeSession(ChannelId id) {
        topics.removeSession(id);
    }

    /**
     * Adds a WebSocket session associated with its channel ID.
     *
     * @param session The WebSocket session to add
     * @return false if stop() already took the sessions to close, then the session is not added
     */
    boolean addSession(WebSocketSession<T, D> session) {
        return sessionRegistry.register(session);
    }

    /**
     * Encodes a message for sending, checking that the encoder returned a value and, for text frames, valid UTF-8.
     *
     * @param message the message.
     * @return the encoded message.
     */
    byte[] encode(T message) {
        byte[] payload = Objects.requireNonNull(configuration.getMessageEncoder().encode(message), "Message encoder returned null!");

        if (!configuration.isRespondWithBinaryFrame() && !isValidUtf8(payload)) {
            throw new IllegalArgumentException("Message encoder returned invalid UTF-8 for a text frame!");
        }

        return payload;
    }

    private static boolean isValidUtf8(byte[] payload) {
        // Most text is ASCII, which is valid UTF-8 and needs no decoding
        int i = 0;
        while (i < payload.length && payload[i] >= 0) {
            i++;
        }

        if (i == payload.length) {
            return true;
        }

        try {
            StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(payload, i, payload.length - i));
            return true;
        } catch (CharacterCodingException exception) {
            return false;
        }
    }

    boolean isStopping() {
        return state == State.STOPPING;
    }

    String getPath() {
        return path;
    }

    WebSocketServerConfiguration<T> getConfiguration() {
        return configuration;
    }

    OpenHandler<T, D> getOpenHandler() {
        return openHandler;
    }

    UpgradeHandler<D> getUpgradeHandler() {
        return upgradeHandler;
    }

    MessageHandler<T, D> getMessageHandler() {
        return messageHandler;
    }

    ErrorHandler<T, D> getErrorHandler() {
        return errorHandler;
    }

    CloseHandler<T, D> getCloseHandler() {
        return closeHandler;
    }

    WritabilityHandler<T, D> getWritabilityHandler() {
        return writabilityHandler;
    }

    WebSocketServerObserver<T, D> getObserver() {
        return observer;
    }
}
