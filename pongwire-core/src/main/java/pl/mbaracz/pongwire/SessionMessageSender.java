package pl.mbaracz.pongwire;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import pl.mbaracz.pongwire.configuration.BackpressurePolicy;
import pl.mbaracz.pongwire.configuration.WebSocketServerConfiguration;

import java.util.function.BiConsumer;
import java.util.function.Supplier;

/**
 * Sends the messages of one session.
 * A message refused because the session is closing or its write buffer is full fails only the returned future.
 * Encoder and write failures are also passed to the callbacks.
 */
final class SessionMessageSender implements MessageSender {

    private final WebSocketServerConfiguration<?> configuration;
    private final Runnable onSent;
    private final BiConsumer<ChannelHandlerContext, Throwable> onEncoderFailure;
    private final BiConsumer<ChannelHandlerContext, Throwable> onWriteFailure;

    SessionMessageSender(
        WebSocketServerConfiguration<?> configuration,
        Runnable onSent,
        BiConsumer<ChannelHandlerContext, Throwable> onEncoderFailure,
        BiConsumer<ChannelHandlerContext, Throwable> onWriteFailure
    ) {
        this.configuration = configuration;
        this.onSent = onSent;
        this.onEncoderFailure = onEncoderFailure;
        this.onWriteFailure = onWriteFailure;
    }

    @Override
    public ChannelFuture send(Supplier<byte[]> payload, ChannelHandlerContext context) {
        Channel channel = context.channel();

        // The checks and the write run in one event-loop task, ordered with inbound Close handling
        if (!channel.eventLoop().inEventLoop()) {
            return sendOnEventLoop(payload, context);
        }

        // No message follows the close frame of either peer (RFC 6455, section 5.5.1)
        if (ConnectionClosing.isClosing(channel)) {
            return channel.newFailedFuture(new IllegalStateException("WebSocket session is closing"));
        }

        // A closed connection is left to the write below, so callers receive the underlying channel failure
        if (configuration.getBackpressurePolicy() == BackpressurePolicy.REJECT_NEW
            && channel.isActive()
            && !channel.isWritable()) {
            return channel.newFailedFuture(new BackpressureException());
        }

        ChannelFuture write;

        try {
            // The array is not copied, so a broadcast encoded once shares it between the sessions
            ByteBuf content = Unpooled.wrappedBuffer(payload.get());
            write = context.writeAndFlush(
                configuration.isRespondWithBinaryFrame() ? new BinaryWebSocketFrame(content) : new TextWebSocketFrame(content)
            );
        } catch (RuntimeException exception) {
            onEncoderFailure.accept(context, exception);
            return channel.newFailedFuture(exception);
        }

        write.addListener(result -> {
            if (result.isSuccess()) {
                onSent.run();
            } else {
                onWriteFailure.accept(context, result.cause());
            }
        });

        return write;
    }

    private ChannelFuture sendOnEventLoop(Supplier<byte[]> payload, ChannelHandlerContext context) {
        Channel channel = context.channel();
        ChannelPromise promise = channel.newPromise();

        try {
            channel.eventLoop().execute(() -> {
                try {
                    send(payload, context).addListener(write -> {
                        if (write.isSuccess()) {
                            promise.trySuccess();
                        } else {
                            promise.tryFailure(write.cause());
                        }
                    });
                } catch (RuntimeException exception) {
                    promise.tryFailure(exception);
                }
            });
        } catch (RuntimeException exception) {
            promise.tryFailure(exception);
        }

        return promise;
    }
}
