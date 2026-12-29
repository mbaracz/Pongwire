package pl.mbaracz.pongwire;

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageDecoder;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageEncoder;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

class BrokerOperationTest {

    private static final class ScriptedTopicBroker implements TopicBroker<String> {

        // Recorded from the test thread, the timeout thread and a second subscribing thread
        private final List<String> calls = new CopyOnWriteArrayList<>();
        private final List<TopicMessageHandler<String>> handlers = new CopyOnWriteArrayList<>();
        private final List<CompletableFuture<Void>> pending = new CopyOnWriteArrayList<>();
        private Function<String, CompletionStage<Void>> answer = _ -> CompletableFuture.completedFuture(null);

        @Override
        public CompletionStage<Void> subscribe(String topic, TopicMessageHandler<String> handler) {
            handlers.add(handler);
            return call("subscribe " + topic);
        }

        @Override
        public CompletionStage<Void> unsubscribe(String topic, TopicMessageHandler<String> handler) {
            return call("unsubscribe " + topic);
        }

        @Override
        public CompletionStage<Void> publish(String topic, String message) {
            return call("publish " + topic + " " + message);
        }

        private CompletionStage<Void> call(String call) {
            calls.add(call);
            return answer.apply(call);
        }

        /**
         * Leaves the calls from now on pending until the test completes them.
         */
        private void holdAnswers() {
            answer = _ -> {
                pending.add(new CompletableFuture<>());
                return pending.getLast();
            };
        }
    }

    private final ScriptedTopicBroker broker = new ScriptedTopicBroker();
    private final List<WebSocketSession<String, Object>> opened = new ArrayList<>();
    private WebSocketServer<String, Object> server;

    @BeforeEach
    void setUp() {
        server = new WebSocketServer<String, Object>()
            .configure(configurer -> configurer
                .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
                .setMessageEncoder(PlainTextMessageEncoder.INSTANCE)
            )
            .topicBroker(broker)
            .onOpen(opened::add);
    }

    @Test
    void shouldLetAnotherThreadSubscribeWhenBrokerIsBeingCalled() {
        WebSocketSession<String, Object> first = connect();
        WebSocketSession<String, Object> second = connect();
        CompletableFuture<Void> unsubscribing = new CompletableFuture<>();

        broker.answer = call -> {
            if (!call.equals("subscribe other")) {
                // The broker returns only after another thread subscribed the second session
                CompletableFuture.supplyAsync(() -> server.subscribe(second, "other"))
                    .orTimeout(5, TimeUnit.SECONDS)
                    .join();
            }
            return call.startsWith("unsubscribe") ? unsubscribing : CompletableFuture.completedFuture(null);
        };

        assertThat(server.subscribe(first, "topic")).as("Subscribe").isCompleted();
        assertThat(server.isSubscribed(second, "other")).as("Second session should be subscribed").isTrue();
        assertThat(server.publish("topic", "message")).as("Publish").isCompleted();

        // The broker gets the second subscribe only when the pending unsubscribe completes
        CompletionStage<Void> unsubscribe = server.unsubscribe(first, "topic");
        CompletionStage<Void> resubscribe = server.subscribe(first, "topic");
        unsubscribing.complete(null);

        assertThat(unsubscribe).as("Unsubscribe").isCompleted();
        assertThat(resubscribe).as("Subscribe after the unsubscribe").isCompleted();
    }

    @Test
    void shouldWaitForSecondOperationWhenThirdIsRequestedAfterFirstCompleted() {
        broker.holdAnswers();
        server.publish("topic", "first");
        server.publish("topic", "second");
        broker.pending.get(0).complete(null);

        server.publish("topic", "third");

        assertThat(broker.calls).as("Second publish is still pending")
            .containsExactly("publish topic first", "publish topic second");

        broker.pending.get(1).complete(null);

        assertThat(broker.calls)
            .containsExactly("publish topic first", "publish topic second", "publish topic third");
    }

    @Test
    void shouldShareResultOfPendingUnsubscribeWhenSessionUnsubscribesAgain() {
        WebSocketSession<String, Object> session = connect();

        server.subscribe(session, "topic");
        broker.holdAnswers();
        server.unsubscribe(session, "topic");

        CompletableFuture<Void> second = server.unsubscribe(session, "topic").toCompletableFuture();

        assertThat(second).as("Second unsubscribe should wait for the first").isNotDone();

        IllegalStateException failure = new IllegalStateException("unsubscribe failed");

        broker.pending.getFirst().completeExceptionally(failure);

        assertThatThrownBy(second::join).hasCause(failure);
        assertThat(broker.calls).containsExactly("subscribe topic", "unsubscribe topic");
    }

    @Test
    void shouldSubscribeBrokerAgainWhenPendingUnsubscribeTimesOut() {
        server.configure(configurer -> configurer.setBrokerOperationTimeout(Duration.ofMillis(100)));
        EmbeddedChannel channel = Util.connect(server);
        WebSocketSession<String, Object> session = opened.getFirst();

        server.subscribe(session, "topic");
        broker.answer = call -> call.startsWith("unsubscribe")
            ? new CompletableFuture<>()
            : CompletableFuture.completedFuture(null);

        // The broker never answers the unsubscribe the new subscribe waits for
        server.unsubscribe(session, "topic");
        CompletableFuture<Void> subscribe = server.subscribe(session, "topic").toCompletableFuture();

        assertThat(subscribe).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(broker.calls).containsExactly("subscribe topic", "unsubscribe topic", "subscribe topic");

        broker.handlers.getLast().onMessage("topic", "delivered");
        channel.runPendingTasks();

        TextWebSocketFrame frame = assertThat(Util.readFromServer(channel)).asInstanceOf(type(TextWebSocketFrame.class)).actual();

        assertThat(frame.text()).isEqualTo("delivered");
        frame.release();
    }

    @Test
    void shouldSubscribeBrokerAgainWhenUnsubscribeQueuedBehindResubscribeIsPending() {
        WebSocketSession<String, Object> session = connect();

        server.subscribe(session, "topic");
        broker.holdAnswers();

        // All three are requested before the broker completes the first
        server.unsubscribe(session, "topic");
        server.subscribe(session, "topic");
        server.unsubscribe(session, "topic");
        broker.pending.get(0).complete(null);
        broker.pending.get(1).complete(null);

        CompletableFuture<Void> last = server.subscribe(session, "topic").toCompletableFuture();

        assertThat(last).as("Subscribe should wait for the pending unsubscribe").isNotDone();

        broker.pending.get(2).complete(null);
        broker.pending.get(3).complete(null);

        assertThat(last).isCompleted();
        assertThat(broker.calls).containsExactly(
            "subscribe topic", "unsubscribe topic", "subscribe topic", "unsubscribe topic", "subscribe topic"
        );
    }

    @Test
    void shouldPublishToNewBrokerWhenBrokerIsReplacedDuringPublish() {
        ScriptedTopicBroker replacement = new ScriptedTopicBroker();

        server.configure(configurer -> configurer.setMessageEncoder(message -> {
            // The message is encoded before it is passed to the broker
            server.topicBroker(replacement);
            return PlainTextMessageEncoder.INSTANCE.encode(message);
        }));

        server.publish("topic", "message").toCompletableFuture().join();

        assertThat(broker.calls).as("Replaced broker").isEmpty();
        assertThat(replacement.calls).as("New broker").containsExactly("publish topic message");
    }

    @Test
    void shouldAcceptSameBrokerWhenSubscriptionIsActive() {
        server.subscribe(connect(), "topic");

        assertThatCode(() -> server.topicBroker(broker)).doesNotThrowAnyException();
    }

    @Test
    void shouldFailOperationWhenBrokerReturnsNull() {
        WebSocketSession<String, Object> session = connect();

        server.subscribe(session, "topic");
        broker.answer = _ -> null;

        CompletableFuture<Void> publish = server.publish("topic", "message").toCompletableFuture();

        assertThatThrownBy(publish::join).hasMessageContaining("Topic broker returned a null CompletionStage");
        assertThat(server.unsubscribe(session, "topic")).as("Unsubscribe").isCompletedExceptionally();
        assertThat(server.subscribe(session, "other")).as("Subscribe").isCompletedExceptionally();
    }

    @Test
    void shouldFailDeliveryWithEncoderFailureWhenObserverFailsToo() {
        server
            .configure(configurer -> configurer.setMessageEncoder(_ -> {
                throw new IllegalStateException("encoder failed");
            }))
            .observer(new WebSocketServerObserver<>() {
                @Override
                public void exception(WebSocketSession<String, Object> session, Throwable exception) {
                    throw new IllegalStateException("observer failed");
                }
            });
        server.subscribe(connect(), "topic");

        assertThatThrownBy(() -> broker.handlers.getFirst().onMessage("topic", "message")).hasMessage("encoder failed");
    }

    @Test
    void shouldWaitForPendingBrokerOperationsWhenServerStops() {
        CompletableFuture<Void> first = new CompletableFuture<>();
        CompletableFuture<Void> second = new CompletableFuture<>();

        server.listen(0);
        server.subscribe(connect(), "first");
        server.subscribe(connect(), "second");
        broker.answer = call -> call.equals("unsubscribe first")
            ? first.completeOnTimeout(null, 250, TimeUnit.MILLISECONDS)
            : second.completeOnTimeout(null, 500, TimeUnit.MILLISECONDS);

        server.stop();

        assertThat(first).as("Stop should return after the first unsubscribe").isCompleted();
        assertThat(second).as("Stop should return after the second unsubscribe").isCompleted();
    }

    @Test
    void shouldStopAfterCloseTimeoutWhenBrokerOperationStaysPending() {
        server.configure(configurer -> configurer.setCloseTimeout(Duration.ofMillis(100)));
        server.listen(0);
        server.subscribe(connect(), "topic");
        broker.answer = _ -> new CompletableFuture<>();

        // The default close timeout is 5 seconds, and the broker operation itself times out only after 30
        assertThat(CompletableFuture.runAsync(server::stop)).succeedsWithin(4, TimeUnit.SECONDS);
    }

    @Test
    void shouldStopWithoutExceptionWhenPendingBrokerOperationFails() {
        server.listen(0);
        server.subscribe(connect(), "topic");
        broker.answer = _ -> CompletableFuture.runAsync(() -> {
            throw new IllegalStateException("broker closed");
        }, CompletableFuture.delayedExecutor(500, TimeUnit.MILLISECONDS));

        assertThatCode(server::stop).doesNotThrowAnyException();
    }

    @Test
    void shouldKeepInterruptWhenStopWaitsForBrokerOperation() {
        server.listen(0);
        server.subscribe(connect(), "topic");
        broker.answer = _ -> new CompletableFuture<>();
        Thread.currentThread().interrupt();

        server.stop();

        assertThat(Thread.interrupted()).as("The caller should still see the interrupt").isTrue();
    }

    private WebSocketSession<String, Object> connect() {
        Util.connect(server);
        return opened.getLast();
    }
}
