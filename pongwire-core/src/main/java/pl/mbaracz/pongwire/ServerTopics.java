package pl.mbaracz.pongwire;

import io.netty.channel.ChannelId;
import io.netty.util.concurrent.EventExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * The topics of one server.
 * Keeps the subscriptions of the sessions, subscribes the broker to every topic with a subscriber
 * and delivers the messages of the broker to the subscribers.
 * {@link WebSocketServer} describes the topic operations.
 */
final class ServerTopics<T, D> {

    private static final Logger LOGGER = LoggerFactory.getLogger(ServerTopics.class);

    // The configuration, encoder and observer may be replaced, so they are read on every use
    private final WebSocketServer<T, D> webSocketServer;
    private final SessionRegistry<T, D> sessionRegistry;
    private volatile TopicBroker<T> topicBroker = new InMemoryTopicBroker<>();
    private final SessionTopicRegistry<T, D> sessionTopicRegistry = new SessionTopicRegistry<>();
    // Read without the lock by publish, changed only under sessionTopicLock
    private final Map<String, CompletableFuture<Void>> topicBrokerOperations = new ConcurrentHashMap<>();
    private final Map<String, BrokerSubscription> brokerSubscriptions = new HashMap<>();
    private final Object sessionTopicLock = new Object();

    private enum BrokerSubscriptionStatus {
        UNSUBSCRIBED,
        SUBSCRIBING,
        SUBSCRIBED,
        UNSUBSCRIBING
    }

    ServerTopics(WebSocketServer<T, D> webSocketServer, SessionRegistry<T, D> sessionRegistry) {
        this.webSocketServer = webSocketServer;
        this.sessionRegistry = sessionRegistry;
    }

    /**
     * Replaces the broker.
     *
     * @throws IllegalStateException if another broker is given
     *                               while subscriptions or operations are still active.
     */
    void setTopicBroker(TopicBroker<T> topicBroker) {
        synchronized (sessionTopicLock) {
            if (this.topicBroker != topicBroker && hasActiveBrokerState()) {
                throw new IllegalStateException(
                    "Topic broker cannot be replaced while subscriptions or operations are still active"
                );
            }

            this.topicBroker = topicBroker;
        }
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

    CompletionStage<Void> subscribe(WebSocketSession<T, D> session, String topic) {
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

    boolean isSubscribed(WebSocketSession<T, D> session, String topic) {
        return sessionTopicRegistry.isSubscribed(session, topic);
    }

    CompletionStage<Void> unsubscribe(WebSocketSession<T, D> session, String topic) {
        BrokerTransition transition;

        synchronized (sessionTopicLock) {
            sessionTopicRegistry.unsubscribe(session, topic);

            transition = !sessionTopicRegistry.hasSubscribers(topic)
                ? prepareBrokerUnsubscribe(topic)
                : BrokerTransition.completed();
        }

        return readOnly(transition.start());
    }

    CompletionStage<Void> unsubscribeAllTopics() {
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

    CompletionStage<Void> publish(String topic, T message) {
        Objects.requireNonNull(topic, "Topic must not be null!");
        Objects.requireNonNull(message, "Message must not be null!");
        TopicBroker<T> broker = topicBroker;

        // A broker may accept the message before it delivers it, so the message is checked here, where the caller
        // sees the failure. The in-memory broker fails the publish from its delivery instead, which encodes once.
        if (!(broker instanceof InMemoryTopicBroker<T>)) {
            try {
                webSocketServer.encode(message);
            } catch (RuntimeException exception) {
                return readOnly(CompletableFuture.failedFuture(exception));
            }
        }

        // The in-memory broker orders the publishes of a topic itself, so only a pending subscription change needs the chain
        if (broker instanceof InMemoryTopicBroker<T> && !topicBrokerOperations.containsKey(topic)) {
            CompletableFuture<Void> result = invokeBroker(
                () -> broker.publish(topic, message),
                webSocketServer.getConfiguration().getBrokerOperationTimeout()
            ).toCompletableFuture();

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
            // Read again under the lock, which setTopicBroker() takes to replace the broker once no operation is active,
            // so the operation registered here never reaches a broker replaced and closed meanwhile
            TopicBroker<T> current = topicBroker;
            operation = prepareBrokerOperation(topic, () -> current.publish(topic, message));
        }

        return readOnly(operation.start());
    }

    private void notifyObserver(Throwable exception) {
        WebSocketServerObserver<T, D> observer = webSocketServer.getObserver();

        if (observer == null) {
            return;
        }

        try {
            observer.exception(null, exception);
        } catch (Throwable observerException) {
            LOGGER.warn("WebSocket server observer failed", observerException);
        }
    }

    Set<String> getTopics() {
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
            payload = webSocketServer.encode(message);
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
            .thenCompose(ignored -> invokeBroker(invocation, webSocketServer.getConfiguration().getBrokerOperationTimeout()))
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
     * Waits, within the close timeout, for the broker operations the closed sessions started, then forgets the broker
     * state of topics without local subscribers. The next listen() subscribes such topics again, also when a broker
     * that was shut down after stop() lost them.
     */
    void settleBrokerState() {
        CompletableFuture<?>[] pending;

        synchronized (sessionTopicLock) {
            pending = topicBrokerOperations.values().toArray(CompletableFuture[]::new);
        }

        try {
            CompletableFuture.allOf(pending).get(webSocketServer.getConfiguration().getCloseTimeout().toNanos(), TimeUnit.NANOSECONDS);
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
     * Removes a disconnected session from the session registry and from its topics.
     * Both happen under one lock,
     * so a concurrent {@link #subscribe} cannot leave the session subscribed.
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
}
