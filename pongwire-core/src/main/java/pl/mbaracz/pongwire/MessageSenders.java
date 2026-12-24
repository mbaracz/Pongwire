package pl.mbaracz.pongwire;

import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import pl.mbaracz.pongwire.configuration.BackpressurePolicy;
import pl.mbaracz.pongwire.configuration.WebSocketServerConfiguration;

import java.util.function.BiFunction;
import java.util.function.Supplier;

/**
 * The steps of sending a message that depend only on the configuration and the state of the channel.
 * Each takes the encoded payload and the context of the session and returns the future of the write.
 */
final class MessageSenders {

    private MessageSenders() {
    }

    /**
     * Determines the message sender based on the WebSocket server configuration.
     *
     * @param configuration the WebSocket server configuration.
     * @return the message sender function, returning the future of the write.
     */
    static BiFunction<Supplier<byte[]>, ChannelHandlerContext, ChannelFuture> getMessageSender(WebSocketServerConfiguration<?> configuration) {
        // The payload is encoded once, so a broadcast can wrap the same array for every session
        if (configuration.isRespondWithBinaryFrame()) {
            return (payload, context) -> context.writeAndFlush(new BinaryWebSocketFrame(Unpooled.wrappedBuffer(payload.get())));
        }
        return (payload, context) -> context.writeAndFlush(new TextWebSocketFrame(Unpooled.wrappedBuffer(payload.get())));
    }

    /**
     * Runs the closing check and the write in one event-loop task, ordered with inbound Close handling.
     */
    static BiFunction<Supplier<byte[]>, ChannelHandlerContext, ChannelFuture> sendOnEventLoop(
        BiFunction<Supplier<byte[]>, ChannelHandlerContext, ChannelFuture> messageSender
    ) {
        return (message, context) -> {
            Channel channel = context.channel();
            if (channel.eventLoop().inEventLoop()) {
                return messageSender.apply(message, context);
            }

            ChannelPromise result = channel.newPromise();
            try {
                channel.eventLoop().execute(() -> {
                    try {
                        messageSender.apply(message, context).addListener(write -> {
                            if (write.isSuccess()) {
                                result.trySuccess();
                            } else {
                                result.tryFailure(write.cause());
                            }
                        });
                    } catch (RuntimeException exception) {
                        result.tryFailure(exception);
                    }
                });
            } catch (RuntimeException exception) {
                result.tryFailure(exception);
            }
            return result;
        };
    }

    /**
     * Fails messages sent after either peer started the closing handshake (RFC 6455, section 5.5.1).
     *
     * @param messageSender the message sender.
     * @return the message sender rejecting messages while the session is closing.
     */
    static BiFunction<Supplier<byte[]>, ChannelHandlerContext, ChannelFuture> rejectMessagesWhileClosing(
        BiFunction<Supplier<byte[]>, ChannelHandlerContext, ChannelFuture> messageSender
    ) {
        return (message, context) -> {
            if (ConnectionClosing.isClosing(context.channel())) {
                return context.channel().newFailedFuture(new IllegalStateException("WebSocket session is closing"));
            }

            return messageSender.apply(message, context);
        };
    }

    /**
     * Rejects new messages while an active connection is unwritable when configured to do so.
     * Closed connections are left to the regular write path so callers receive the underlying channel failure.
     *
     * @param messageSender      the message sender.
     * @param backpressurePolicy the configured backpressure policy.
     * @return the sender applying the configured policy.
     */
    static BiFunction<Supplier<byte[]>, ChannelHandlerContext, ChannelFuture> rejectMessagesUnderBackpressure(
        BiFunction<Supplier<byte[]>, ChannelHandlerContext, ChannelFuture> messageSender,
        BackpressurePolicy backpressurePolicy
    ) {
        if (backpressurePolicy != BackpressurePolicy.REJECT_NEW) {
            return messageSender;
        }

        return (message, context) -> {
            Channel channel = context.channel();

            if (channel.isActive() && !channel.isWritable()) {
                return channel.newFailedFuture(new BackpressureException());
            }

            return messageSender.apply(message, context);
        };
    }
}
