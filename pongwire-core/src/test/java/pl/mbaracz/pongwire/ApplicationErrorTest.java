package pl.mbaracz.pongwire;

import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageDecoder;
import pl.mbaracz.pongwire.message.impl.plain.PlainTextMessageEncoder;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.type;

class ApplicationErrorTest {

    private static final class CustomTopicBroker implements TopicBroker<String> {

        private final List<String> published = new ArrayList<>();

        @Override
        public CompletionStage<Void> subscribe(String topic, TopicMessageHandler<String> handler) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> unsubscribe(String topic, TopicMessageHandler<String> handler) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> publish(String topic, String message) {
            published.add(message);
            return CompletableFuture.completedFuture(null);
        }
    }

    private final List<Throwable> errors = new ArrayList<>();
    private final List<Throwable> observed = new ArrayList<>();
    private WebSocketServer<String, Object> server;

    @BeforeEach
    void setUp() {
        server = new WebSocketServer<String, Object>()
            .configure(configurer -> configurer
                .setMessageDecoder(PlainTextMessageDecoder.INSTANCE)
                .setMessageEncoder(PlainTextMessageEncoder.INSTANCE)
            )
            .onError((_, exception) -> errors.add(exception))
            .observer(new WebSocketServerObserver<>() {
                @Override
                public void exception(WebSocketSession<String, Object> session, Throwable exception) {
                    observed.add(exception);
                }
            });
    }

    // Application code written in Kotlin can throw a checked exception without declaring it
    private static List<Throwable> failures() {
        return List.of(new StackOverflowError("application failed"), new IOException("application failed"));
    }

    // What a pool can throw when it fails to start a thread
    private static List<Throwable> executorFailures() {
        return List.of(
            new OutOfMemoryError("unable to create native thread"),
            new IllegalStateException("application failed"),
            new IOException("application failed")
        );
    }

    @ParameterizedTest
    @MethodSource("failures")
    @Timeout(20)
    void shouldFailSendWhenMessageSentFromAnotherThreadCannotBeEncoded(Throwable failure) throws Exception {
        CompletableFuture<WebSocketSession<String, Object>> opened = new CompletableFuture<>();
        HttpClient client = HttpClient.newHttpClient();

        server
            .configure(configurer -> configurer.setMessageEncoder(_ -> throwUndeclared(failure)))
            .onOpen(opened::complete)
            .listen(0);

        try {
            client.newWebSocketBuilder()
                .buildAsync(URI.create("ws://127.0.0.1:" + server.getLocalAddress().getPort()), new WebSocket.Listener() {
                })
                .get(5, TimeUnit.SECONDS);

            CompletableFuture<Void> send = opened.get(5, TimeUnit.SECONDS).sendMessageAsync("message").toCompletableFuture();

            assertThatThrownBy(() -> send.get(5, TimeUnit.SECONDS)).cause().isSameAs(failure);
            assertThat(errors).as("Error handler should receive the failure").containsExactly(failure);
            assertThat(observed).as("Observer should receive the failure").containsExactly(failure);
        } finally {
            client.shutdownNow();
            server.stop();
        }
    }

    @ParameterizedTest
    @MethodSource("failures")
    void shouldFailSendWhenMessageSentFromCallbackCannotBeEncoded(Throwable failure) {
        List<CompletableFuture<Void>> sends = new ArrayList<>();

        server
            .configure(configurer -> configurer.setMessageEncoder(_ -> throwUndeclared(failure)))
            .onMessage((session, message) -> sends.add(session.sendMessageAsync(message).toCompletableFuture()));

        Util.sendFromClient(Util.connect(server), new TextWebSocketFrame("message"));

        assertThat(sends).as("Send should return its stage").hasSize(1);
        assertThatThrownBy(sends.getFirst()::join).cause().isSameAs(failure);
        assertThat(errors).as("Error handler should receive the failure").containsExactly(failure);
        assertThat(observed).as("Observer should receive the failure").containsExactly(failure);
    }

    @ParameterizedTest
    @MethodSource("failures")
    void shouldFailPublishWhenMessageForCustomBrokerCannotBeEncoded(Throwable failure) {
        CustomTopicBroker broker = new CustomTopicBroker();

        server
            .configure(configurer -> configurer.setMessageEncoder(_ -> throwUndeclared(failure)))
            .topicBroker(broker);

        CompletableFuture<Void> publish = server.publish("topic", "message").toCompletableFuture();

        assertThatThrownBy(publish::join).cause().isSameAs(failure);
        assertThat(broker.published).as("Broker should not get the message").isEmpty();
    }

    @ParameterizedTest
    @MethodSource("failures")
    void shouldReportFailureToObserverWhenDeliveredTopicMessageCannotBeEncoded(Throwable failure) {
        server
            .configure(configurer -> configurer.setMessageEncoder(_ -> throwUndeclared(failure)))
            .onOpen(session -> server.subscribe(session, "topic"));
        Util.connect(server);

        CompletableFuture<Void> publish = server.publish("topic", "message").toCompletableFuture();

        assertThatThrownBy(publish::join).cause().isSameAs(failure);
        assertThat(observed).as("Observer should receive the failure").containsExactly(failure);
    }

    @ParameterizedTest
    @MethodSource("failures")
    void shouldRespondWithInternalServerErrorWhenUpgradeHandlerFails(Throwable failure) {
        server.onUpgrade((_, _) -> throwUndeclared(failure));
        EmbeddedChannel channel = Util.newEmbeddedChannel(new WebSocketServerChannelInitializer<>(server));

        Util.performHandshake(channel, "/");

        assertThat(Util.readResponseFromServer(channel)).as("Response")
            .extracting(HttpResponse::status)
            .isEqualTo(HttpResponseStatus.INTERNAL_SERVER_ERROR);
        assertThat(channel.isOpen()).as("Connection should be closed").isFalse();
        assertThat(errors).as("Error handler should receive the failure").containsExactly(failure);
        assertThat(observed).as("Observer should receive the failure").containsExactly(failure);
    }

    @ParameterizedTest
    @MethodSource("failures")
    void shouldCloseSessionAndCallCloseHandlerWhenCallbackExecutorFails(Throwable failure) {
        AtomicBoolean failing = new AtomicBoolean();
        List<Integer> closeCodes = new ArrayList<>();

        server
            .configure(configurer -> configurer.setCallbackExecutor(task -> {
                if (failing.get()) {
                    throwUndeclared(failure);
                }

                task.run();
            }))
            .onMessage((_, _) -> {})
            .onClose((_, _, code) -> closeCodes.add(code));
        EmbeddedChannel channel = Util.connect(server);

        // The executor fails only for the message callback and accepts the later ones
        failing.set(true);
        Util.sendFromClient(channel, new TextWebSocketFrame("message"));
        failing.set(false);

        CloseWebSocketFrame closeFrame = assertThat(Util.readFromServer(channel))
            .as("Should send a close frame")
            .asInstanceOf(type(CloseWebSocketFrame.class))
            .actual();

        assertThat(closeFrame.statusCode()).as("Close status").isEqualTo(WebSocketCloseStatus.TRY_AGAIN_LATER.code());
        closeFrame.release();
        channel.close();

        assertThat(closeCodes).as("Close handler should be called").containsExactly(WebSocketCloseStatus.TRY_AGAIN_LATER.code());
        assertThat(errors).as("Error handler should receive one failure").hasSize(1);
        assertThat(errors.getFirst()).isInstanceOf(RejectedExecutionException.class).cause().isSameAs(failure);
        assertThat(observed).as("Observer should receive the same failure").isEqualTo(errors);
    }

    @ParameterizedTest
    @MethodSource("executorFailures")
    void shouldNotRunRejectedCallbacksLaterWhenCallbackExecutorFailsAfterQueueingThem(Throwable failure) {
        List<Runnable> queued = new ArrayList<>();
        List<String> events = new ArrayList<>();

        server
            .configure(configurer -> configurer.setCallbackExecutor(task -> {
                // Like a ForkJoinPool that cannot start a thread for the task it queued
                queued.add(task);
                throwUndeclared(failure);
            }))
            .onMessage((_, message) -> events.add(message))
            .onClose((_, _, code) -> events.add("close " + code));
        EmbeddedChannel channel = Util.connect(server);

        Util.sendFromClient(channel, new TextWebSocketFrame("message"));
        channel.close();

        // The pool gets a thread later and runs what it queued
        queued.forEach(Runnable::run);

        assertThat(events).as("Message should be dropped and the close handler called once").containsExactly("close 1013");
    }

    @ParameterizedTest
    @MethodSource("executorFailures")
    void shouldNotRejectCallbacksWhenCallbackExecutorFailsAfterRunningThemOnAnotherThread(Throwable failure) {
        List<String> events = new ArrayList<>();

        server
            .configure(configurer -> configurer.setCallbackExecutor(task -> {
                // Like a ForkJoinPool that fails to start another thread after a running one took the task
                CompletableFuture.runAsync(task).join();
                throwUndeclared(failure);
            }))
            .onMessage((_, message) -> events.add(message))
            .onClose((_, _, code) -> events.add("close " + code));
        EmbeddedChannel channel = Util.connect(server);

        Util.sendFromClient(channel, new TextWebSocketFrame("message"));
        channel.close();

        assertThat(events).as("Message should be handled and the close handler called once").containsExactly("message", "close 1006");
    }

    @SuppressWarnings("unchecked")
    private static <R, E extends Throwable> R throwUndeclared(Throwable failure) throws E {
        throw (E) failure;
    }
}
