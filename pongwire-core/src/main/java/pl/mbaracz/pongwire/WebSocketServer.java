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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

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

    private volatile TopicBroker<T> topicBroker = new InMemoryTopicBroker<>();
    private volatile WebSocketServerConfiguration<T> configuration = WebSocketServerConfiguration.<T>builder().build();
    private final SessionRegistry<T, D> sessionRegistry = new SessionRegistry<>();
    private final AtomicInteger connections = new AtomicInteger();
    private final Map<InetAddress, Integer> connectionsByAddress = new ConcurrentHashMap<>();
    private final SessionTopicRegistry<T, D> sessionTopicRegistry = new SessionTopicRegistry<>();
    // Read without the lock by publish, changed only under sessionTopicLock
    private final Map<String, CompletableFuture<Void>> topicBrokerOperations = new ConcurrentHashMap<>();
    private final Map<String, BrokerSubscription> brokerSubscriptions = new HashMap<>();
    private final Object sessionTopicLock = new Object();

    private enum State {
        STOPPED,
        RUNNING,
        STOPPING
    }

    private enum BrokerSubscriptionStatus {
        UNSUBSCRIBED,
        SUBSCRIBING,
        SUBSCRIBED,
        UNSUBSCRIBING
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

            synchronized (sessionTopicLock) {
                if (this.topicBroker != topicBroker && hasActiveBrokerState()) {
                    throw new IllegalStateException(
                        "Topic broker cannot be replaced while subscriptions or operations are still active"
                    );
                }

                this.topicBroker = topicBroker;
            }
        }
        return this;
    }

    /**
     * An operation that completed counts as finished although its bookkeeping callback may still be queued,
     * because the completion wakes stop() before the callbacks run.
     */
    private boolean hasActiveBrokerState() {
        return topicBrokerOperations.values().stream().anyMatch(operation -> !operation.isDone())
            || brokerSubscriptions.values().stream()
                .anyMatch(subscription -> subscription.status != BrokerSubscriptionStatus.UNSUBSCRIBED);
    }

    /**
     * Creates the handler of one broker subscription.
     * It delivers only while it is the handler of the subscription the server tracks for the topic, so a handler
     * a broker still holds after a failed or timed-out unsubscribe, or a replaced broker, delivers nothing.
     */
    private TopicMessageHandler<T> newTopicMessageHandler(BrokerSubscription subscription) {
        return new TopicMessageHandler<>() {
            @Override
            public void onMessage(String topic, T message) {
                Collection<WebSocketSession<T, D>> subscribers;

                // The subscribers are taken with the check, so a handler retired meanwhile cannot deliver to the
                // subscribers of the subscription that replaced it
                synchronized (sessionTopicLock) {
                    if (brokerSubscriptions.get(topic) != subscription || subscription.handler != this) {
                        return;
                    }
                    subscribers = sessionTopicRegistry.getSubscribers(topic);
                }

                handleTopicMessage(subscribers, message);
            }
        };
    }

    /**
     * One subscribe call to the broker.
     * A subscription the broker completes after the server gave up on it, e.g. after its timeout, was forgotten
     * already, so the broker is asked to drop the handler, whichever of the two happens second.
     */
    private final class SubscribeAttempt {

        private final TopicBroker<T> broker;
        private final String topic;
        private final TopicMessageHandler<T> handler;
        private final AtomicBoolean retired = new AtomicBoolean();
        private final AtomicBoolean subscribed = new AtomicBoolean();
        private final AtomicBoolean dropped = new AtomicBoolean();

        private SubscribeAttempt(TopicBroker<T> broker, String topic, TopicMessageHandler<T> handler) {
            this.broker = broker;
            this.topic = topic;
            this.handler = handler;
        }

        private CompletionStage<Void> subscribe() {
            CompletionStage<Void> stage = broker.subscribe(topic, handler);

            stage.whenComplete((ignored, failure) -> {
                if (failure == null) {
                    subscribed.set(true);
                    dropIfRetired();
                }
            });
            return stage;
        }

        /**
         * Gives the attempt up once the server's stage of it fails, e.g. by its timeout.
         */
        private void retireOnFailure(PendingBrokerOperation operation) {
            operation.result.whenComplete((ignored, failure) -> {
                if (failure != null) {
                    retired.set(true);
                    dropIfRetired();
                }
            });
        }

        private void dropIfRetired() {
            if (retired.get() && subscribed.get() && dropped.compareAndSet(false, true)) {
                broker.unsubscribe(topic, handler);
            }
        }
    }

    /**
     * Retires the handler of a timed-out operation, also when a later operation of the topic superseded its
     * bookkeeping, unless that operation installed another handler already.
     * The broker may still hold the handler, and it must not deliver to the subscription that replaces it.
     */
    private void retireOnTimeout(BrokerSubscription subscription, TopicMessageHandler<T> handler, Throwable failure) {
        if (failure != null && timedOut(failure) && subscription.handler == handler) {
            subscription.handler = null;
        }
    }

    private static boolean timedOut(Throwable failure) {
        Throwable cause = failure instanceof CompletionException && failure.getCause() != null ? failure.getCause() : failure;
        return cause instanceof TimeoutException;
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
        PendingBrokerOperation operation = null;
        CompletionStage<Void> result;
        long attempt;

        synchronized (sessionTopicLock) {
            if (!sessionRegistry.contains(session)) {
                return readOnly(CompletableFuture.failedFuture(new IllegalStateException("WebSocket session is not connected")));
            }

            attempt = sessionTopicRegistry.subscribe(session, topic);

            BrokerSubscription subscription = brokerSubscriptions.computeIfAbsent(
                topic,
                ignored -> new BrokerSubscription()
            );

            if (subscription.status == BrokerSubscriptionStatus.SUBSCRIBED) {
                return readOnly(CompletableFuture.completedFuture(null));
            } else if (subscription.status == BrokerSubscriptionStatus.SUBSCRIBING) {
                result = subscription.settled;
            } else if (subscription.status == BrokerSubscriptionStatus.UNSUBSCRIBING) {
                operation = prepareBrokerSubscribeAfterUnsubscribe(topic, subscription);
                result = subscription.settled;
            } else {
                TopicBroker<T> broker = topicBroker;
                TopicMessageHandler<T> handler = newTopicMessageHandler(subscription);
                subscription.handler = handler;
                SubscribeAttempt brokerAttempt = new SubscribeAttempt(broker, topic, handler);
                operation = prepareBrokerOperation(topic, brokerAttempt::subscribe);
                brokerAttempt.retireOnFailure(operation);
                result = trackBrokerTransition(
                    topic,
                    subscription,
                    operation.result,
                    BrokerSubscriptionStatus.SUBSCRIBING,
                    BrokerSubscriptionStatus.SUBSCRIBED,
                    BrokerSubscriptionStatus.UNSUBSCRIBED,
                    broker,
                    () -> handler
                );
            }
        }

        // A failed broker subscription leaves the session unsubscribed, so the failed stage tells the whole truth.
        // The caller's stage completes after the rollback and the broker state settled, so its continuations see them.
        CompletionStage<Void> settled = result.whenComplete((ignored, failure) -> {
            if (failure != null) {
                synchronized (sessionTopicLock) {
                    // Only the membership of this attempt, a later subscribe of the session may own it now
                    sessionTopicRegistry.unsubscribe(session, topic, attempt);
                    BrokerSubscription subscription = brokerSubscriptions.get(topic);

                    // A later attempt may have subscribed the broker meanwhile, and a failed unsubscribe keeps it subscribed
                    if (subscription != null
                        && subscription.status == BrokerSubscriptionStatus.UNSUBSCRIBED
                        && subscription.transition == null
                        && !sessionTopicRegistry.hasSubscribers(topic)) {
                        brokerSubscriptions.remove(topic, subscription);
                    }
                }
            }
        });

        start(operation);

        return readOnly(settled);
    }

    /**
     * Checks if a WebSocket session is subscribed to a given topic.
     *
     * @param session The WebSocket session to check.
     * @param topic   The topic to check the subscription for.
     * @return true if the session is subscribed to the topic, false otherwise.
     */
    public boolean isSubscribed(WebSocketSession<T, D> session, String topic) {
        return sessionTopicRegistry.isSubscribed(session, topic);
    }

    /**
     * Unsubscribes a WebSocket session from a given topic.
     *
     * @param session The WebSocket session to unsubscribe.
     * @param topic   The topic to unsubscribe the session from.
     * @return A stage completed when any required broker unsubscription has completed
     */
    public CompletionStage<Void> unsubscribe(WebSocketSession<T, D> session, String topic) {
        BrokerTransition transition;

        synchronized (sessionTopicLock) {
            sessionTopicRegistry.unsubscribe(session, topic);

            transition = !sessionTopicRegistry.hasSubscribers(topic)
                ? prepareBrokerUnsubscribe(topic)
                : BrokerTransition.completed();
        }

        return readOnly(transition.start());
    }

    /**
     * Unsubscribes all WebSocket sessions from all topics.
     *
     * @return A stage completed when all broker unsubscriptions have completed
     */
    public CompletionStage<Void> unsubscribeAllTopics() {
        List<BrokerTransition> transitions = new ArrayList<>();

        synchronized (sessionTopicLock) {
            Set<String> topics = new HashSet<>(sessionTopicRegistry.getTopics());
            topics.addAll(brokerSubscriptions.keySet());

            for (String topic : topics) {
                transitions.add(prepareBrokerUnsubscribe(topic));
            }
            sessionTopicRegistry.clear();
        }

        return readOnly(startAll(transitions));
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
        Objects.requireNonNull(topic, "Topic must not be null!");
        Objects.requireNonNull(message, "Message must not be null!");
        TopicBroker<T> broker = topicBroker;

        // A broker may accept the message before it delivers it, so the message is checked here, where the caller
        // sees the failure. The in-memory broker fails the publish from its delivery instead, which encodes once.
        if (!(broker instanceof InMemoryTopicBroker<T>)) {
            try {
                encode(message);
            } catch (RuntimeException exception) {
                return readOnly(CompletableFuture.failedFuture(exception));
            }
        }

        // The in-memory broker orders the publishes of a topic itself, so only a pending subscription change needs the chain
        if (broker instanceof InMemoryTopicBroker<T> && !topicBrokerOperations.containsKey(topic)) {
            CompletableFuture<Void> result = invokeBroker(() -> broker.publish(topic, message), configuration.getBrokerOperationTimeout())
                .toCompletableFuture();

            if (!result.isDone()) {
                // Delivery waits behind another topic of the same stripe, a later subscription change must not overtake it
                synchronized (sessionTopicLock) {
                    CompletableFuture<Void> previous = topicBrokerOperations.get(topic);
                    trackBrokerOperation(topic, previous == null ? result : CompletableFuture.allOf(previous, result));
                }
            }
            return readOnly(result);
        }

        PendingBrokerOperation operation;

        synchronized (sessionTopicLock) {
            // Read again under the lock, which topicBroker() takes to replace the broker once no operation is active,
            // so the operation registered here never reaches a broker replaced and closed meanwhile
            TopicBroker<T> current = topicBroker;
            operation = prepareBrokerOperation(topic, () -> current.publish(topic, message));
        }

        return readOnly(operation.start());
    }

    private void notifyObserver(Throwable exception) {
        WebSocketServerObserver<T, D> observer = this.observer;

        if (observer == null) {
            return;
        }

        try {
            observer.exception(null, exception);
        } catch (Throwable observerException) {
            LOGGER.warn("WebSocket server observer failed", observerException);
        }
    }

    /**
     * Retrieves a snapshot of all the topics to which WebSocket sessions are subscribed.
     * The returned set is unmodifiable and does not change when sessions subscribe or unsubscribe later.
     *
     * @return A set of topics
     */
    public Set<String> getTopics() {
        return sessionTopicRegistry.getTopics();
    }

    /**
     * Delivers a topic message to the subscribers with one task per event loop, so the publishing thread does not
     * write to every subscriber itself. The task is queued even on the current event loop, so each subscriber
     * receives the messages of a topic in the order of the broker.
     *
     * @param subscribers the subscribers of the topic.
     * @param message     the message.
     */
    private void handleTopicMessage(Collection<WebSocketSession<T, D>> subscribers, T message) {
        Map<EventExecutor, List<WebSocketSession<T, D>>> subscribersByLoop = new HashMap<>();
        byte[] payload;

        // Encoded once for all subscribers, a failure fails the delivery instead of every connection.
        // A message another node published is encoded only here, so its failure is reported to the observer
        // before the broker sees it.
        try {
            payload = encode(message);
        } catch (RuntimeException exception) {
            LOGGER.error("Could not encode a topic message", exception);
            notifyObserver(exception);
            throw exception;
        }

        for (WebSocketSession<T, D> session : subscribers) {
            subscribersByLoop.computeIfAbsent(session.getChannelContext().executor(), ignored -> new ArrayList<>()).add(session);
        }

        subscribersByLoop.forEach((loop, sessions) -> {
            try {
                loop.execute(() -> sessions.forEach(session -> session.sendEncoded(payload)));
            } catch (RejectedExecutionException exception) {
                // The event loop is shutting down and closes its sessions
                LOGGER.debug("Dropped topic message for {} sessions on a terminated event loop", sessions.size());
            }
        });
    }

    private PendingBrokerOperation prepareBrokerSubscribeAfterUnsubscribe(
        String topic,
        BrokerSubscription subscription
    ) {
        CompletionStage<Void> unsubscribing = subscription.transition;
        TopicBroker<T> broker = topicBroker;
        TopicMessageHandler<T> handler = newTopicMessageHandler(subscription);
        AtomicBoolean unsubscribeFailed = new AtomicBoolean();
        SubscribeAttempt attempt = new SubscribeAttempt(broker, topic, handler);
        PendingBrokerOperation operation = prepareBrokerOperation(topic,
            () -> unsubscribing.handle((ignored, failure) -> failure)
                .thenCompose(failure -> {
                    // A failed unsubscribe keeps the broker and handler it worked on subscribed, which the subscription
                    // still holds, a timed-out one may still remove the handler later
                    if (failure != null && !timedOut(failure)) {
                        unsubscribeFailed.set(true);
                        return CompletableFuture.completedFuture(null);
                    }
                    synchronized (sessionTopicLock) {
                        subscription.handler = handler;
                    }
                    return attempt.subscribe()
                        .thenRun(() -> {
                            synchronized (sessionTopicLock) {
                                subscription.broker = broker;
                            }
                        });
                }));
        attempt.retireOnFailure(operation);

        subscription.status = BrokerSubscriptionStatus.SUBSCRIBING;
        subscription.transition = operation.result;
        subscription.settled = operation.result.whenComplete((ignored, failure) -> {
            synchronized (sessionTopicLock) {
                retireOnTimeout(subscription, handler, failure);

                if (subscription.transition != operation.result) {
                    return;
                }

                subscription.transition = null;

                subscription.status = failure == null
                    ? BrokerSubscriptionStatus.SUBSCRIBED
                    : BrokerSubscriptionStatus.UNSUBSCRIBED;

                if (failure != null) {
                    subscription.broker = null;
                    subscription.handler = null;
                } else if (!unsubscribeFailed.get()) {
                    subscription.broker = broker;
                }
            }
        });
        return operation;
    }

    private BrokerTransition prepareBrokerUnsubscribe(String topic) {
        BrokerSubscription subscription = brokerSubscriptions.get(topic);

        if (subscription == null || subscription.status == BrokerSubscriptionStatus.UNSUBSCRIBED) {
            brokerSubscriptions.remove(topic);
            return BrokerTransition.completed();
        }

        if (subscription.status == BrokerSubscriptionStatus.UNSUBSCRIBING) {
            return new BrokerTransition(subscription.transition, null);
        }

        TopicBroker<T> broker = subscription.broker;
        // The handler the unsubscribe works on is known once it runs, an earlier resubscribe may install another one
        AtomicReference<TopicMessageHandler<T>> handler = new AtomicReference<>();
        Supplier<CompletionStage<Void>> invocation = getCompletionStageSupplier(topic, subscription, broker, handler);
        PendingBrokerOperation operation = prepareBrokerOperation(topic, invocation);

        CompletionStage<Void> result = trackBrokerTransition(
            topic,
            subscription,
            operation.result,
            BrokerSubscriptionStatus.UNSUBSCRIBING,
            BrokerSubscriptionStatus.UNSUBSCRIBED,
            BrokerSubscriptionStatus.SUBSCRIBED,
            broker,
            handler::get
        );

        return new BrokerTransition(result, operation);
    }

    private Supplier<CompletionStage<Void>> getCompletionStageSupplier(
        String topic,
        BrokerSubscription subscription,
        TopicBroker<T> broker,
        AtomicReference<TopicMessageHandler<T>> handler
    ) {
        CompletionStage<Void> subscribing = subscription.status == BrokerSubscriptionStatus.SUBSCRIBING
            ? subscription.transition
            : null;

        if (subscribing == null) {
            handler.set(subscription.handler);
            return () -> broker.unsubscribe(topic, handler.get());
        }

        return () -> subscribing.handle((ignored, failure) -> failure).thenCompose(failure -> {
            if (failure != null) {
                return CompletableFuture.completedFuture(null);
            }

            TopicBroker<T> activeBroker;
            TopicMessageHandler<T> activeHandler;

            synchronized (sessionTopicLock) {
                activeBroker = subscription.broker;
                activeHandler = subscription.handler;
            }
            handler.set(activeHandler);
            return activeBroker.unsubscribe(topic, activeHandler);
        });
    }

    private CompletionStage<Void> trackBrokerTransition(
        String topic,
        BrokerSubscription subscription,
        CompletableFuture<Void> transition,
        BrokerSubscriptionStatus pendingStatus,
        BrokerSubscriptionStatus successStatus,
        BrokerSubscriptionStatus failureStatus,
        TopicBroker<T> broker,
        Supplier<TopicMessageHandler<T>> handler
    ) {
        subscription.status = pendingStatus;
        subscription.transition = transition;
        subscription.broker = broker;

        subscription.settled = transition.whenComplete((ignored, failure) -> {
            synchronized (sessionTopicLock) {
                retireOnTimeout(subscription, handler.get(), failure);

                if (subscription.transition != transition) {
                    return;
                }

                // After a timeout the broker may still complete the operation, so the subscription is forgotten
                // and subscribed again with a new handler when needed
                subscription.status = failure == null
                    ? successStatus
                    : timedOut(failure) ? BrokerSubscriptionStatus.UNSUBSCRIBED : failureStatus;
                subscription.transition = null;

                if (subscription.status == BrokerSubscriptionStatus.UNSUBSCRIBED) {
                    subscription.broker = null;
                    subscription.handler = null;

                    if (!sessionTopicRegistry.hasSubscribers(topic)) {
                        brokerSubscriptions.remove(topic, subscription);
                    }
                }
            }
        });
        return subscription.settled;
    }

    /**
     * Adds a broker operation to the per-topic chain while the caller holds {@link #sessionTopicLock}.
     * The returned operation must be started after releasing that lock, so even a synchronous broker
     * implementation is never invoked while local session state is locked.
     */
    private PendingBrokerOperation prepareBrokerOperation(
        String topic,
        Supplier<CompletionStage<Void>> invocation
    ) {
        Objects.requireNonNull(topic, "Topic must not be null!");

        CompletableFuture<Void> trigger = new CompletableFuture<>();

        CompletableFuture<Void> previous = topicBrokerOperations.get(topic);

        CompletionStage<Void> predecessor = previous == null
            ? CompletableFuture.completedFuture(null)
            : previous.handle((result, failure) -> null);

        CompletableFuture<Void> result = predecessor
            .thenCompose(ignored -> trigger)
            .thenCompose(ignored -> invokeBroker(invocation, configuration.getBrokerOperationTimeout()))
            .toCompletableFuture();

        trackBrokerOperation(topic, result);

        return new PendingBrokerOperation(result, trigger);
    }

    /**
     * Makes the operation the last one of the topic until it completes, while the caller holds {@link #sessionTopicLock}.
     */
    private void trackBrokerOperation(String topic, CompletableFuture<Void> operation) {
        topicBrokerOperations.put(topic, operation);

        operation.whenComplete((result, failure) -> {
            synchronized (sessionTopicLock) {
                topicBrokerOperations.remove(topic, operation);
            }
        });
    }

    private static CompletionStage<Void> invokeBroker(Supplier<CompletionStage<Void>> invocation, Duration timeout) {
        try {
            CompletionStage<Void> stage = Objects.requireNonNull(invocation.get(), "Topic broker returned a null CompletionStage");

            // A copy times out, so a stuck broker call fails this operation without completing the broker's own stage
            return stage.toCompletableFuture().copy().orTimeout(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (Throwable throwable) {
            return CompletableFuture.failedFuture(throwable);
        }
    }

    /**
     * Returns a view of the stage the caller cannot complete, so e.g. orTimeout() or cancel() on it does not change
     * the broker operations the server tracks.
     */
    private static CompletionStage<Void> readOnly(CompletionStage<Void> stage) {
        return stage.toCompletableFuture().minimalCompletionStage();
    }

    private static CompletionStage<Void> start(PendingBrokerOperation operation) {
        return operation == null ? CompletableFuture.completedFuture(null) : operation.start();
    }

    private static CompletionStage<Void> startAll(List<BrokerTransition> transitions) {
        CompletableFuture<?>[] results = transitions.stream()
            .map(BrokerTransition::start)
            .map(CompletionStage::toCompletableFuture)
            .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(results);
    }

    private final class BrokerSubscription {

        private BrokerSubscriptionStatus status = BrokerSubscriptionStatus.UNSUBSCRIBED;
        private CompletableFuture<Void> transition;
        // The transition once its bookkeeping ran, what callers wait for
        private CompletableFuture<Void> settled;
        private TopicBroker<T> broker;
        private TopicMessageHandler<T> handler;
    }

    private record BrokerTransition(CompletionStage<Void> result, PendingBrokerOperation operation) {

        static BrokerTransition completed() {
            return new BrokerTransition(CompletableFuture.completedFuture(null), null);
        }

        CompletionStage<Void> start() {
            if (operation != null) {
                operation.start();
            }
            return result;
        }
    }

    private record PendingBrokerOperation(CompletableFuture<Void> result, CompletableFuture<Void> trigger) {
        CompletionStage<Void> start() {
            trigger.complete(null);
            return result;
        }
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
                settleBrokerState();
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
     * Waits, within the close timeout, for the broker operations the closed sessions started, then forgets the broker
     * state of topics without local subscribers. The next listen() subscribes such topics again, also when a broker
     * that was shut down after stop() lost them.
     */
    private void settleBrokerState() {
        CompletableFuture<?>[] pending;

        synchronized (sessionTopicLock) {
            pending = topicBrokerOperations.values().toArray(CompletableFuture[]::new);
        }

        try {
            CompletableFuture.allOf(pending).get(configuration.getCloseTimeout().toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException exception) {
            LOGGER.warn("Topic broker operations did not complete within the close timeout");
        } catch (ExecutionException exception) {
            // Already logged by the session that started the operation
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }

        // A completed transition may not have run its bookkeeping callback yet, see hasActiveBrokerState()
        synchronized (sessionTopicLock) {
            brokerSubscriptions.entrySet().removeIf(entry ->
                (entry.getValue().transition == null || entry.getValue().transition.isDone())
                    && !sessionTopicRegistry.hasSubscribers(entry.getKey()));
        }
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
        List<BrokerTransition> transitions = new ArrayList<>();

        synchronized (sessionTopicLock) {
            WebSocketSession<T, D> session = sessionRegistry.remove(id);

            if (session != null) {
                for (String topic : sessionTopicRegistry.unsubscribeAll(session)) {
                    transitions.add(prepareBrokerUnsubscribe(topic));
                }
            }
        }

        startAll(transitions).whenComplete((ignored, failure) -> {
            if (failure != null) {
                LOGGER.warn("Failed to unsubscribe disconnected session from topic broker", failure);
            }
        });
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
