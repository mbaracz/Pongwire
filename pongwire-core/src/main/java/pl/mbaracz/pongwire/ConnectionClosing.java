package pl.mbaracz.pongwire;

import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import io.netty.util.AttributeKey;

import java.time.Duration;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Closes WebSocket connections (RFC 6455, section 7).
 * Keeps who started closing each connection and the status reported to its close handler.
 * Every method except {@link #start} runs on the event loop of the channel.
 */
final class ConnectionClosing {

    private enum State {
        CLIENT_STARTED,
        SERVER_STARTED,
        SERVER_FAILED
    }

    private static final AttributeKey<State> STATE = AttributeKey.valueOf(ConnectionClosing.class, "state");

    // The status reported to the close handler. The first one set stays, whatever happens while the connection closes.
    private static final AttributeKey<CloseInfo> CLOSE_INFO =
        AttributeKey.valueOf(ConnectionClosing.class, "closeInfo");

    private ConnectionClosing() {
    }

    /**
     * Sends the close frame and closes the connection if the client does not answer it within the timeout.
     * Does nothing but release the frame if either peer already started closing the connection.
     *
     * @param channel the channel of the WebSocket connection.
     * @param frame   the close frame to send.
     * @param timeout the time to wait for the close frame of the client.
     * @return the future completed when the connection is closed.
     */
    static ChannelFuture start(Channel channel, CloseWebSocketFrame frame, Duration timeout) {
        if (channel.eventLoop().inEventLoop()) {
            startOnEventLoop(channel, frame, timeout);
        } else {
            try {
                channel.eventLoop().execute(() -> startOnEventLoop(channel, frame, timeout));
            } catch (RuntimeException exception) {
                frame.release();
                channel.close();
            }
        }
        return channel.closeFuture();
    }

    private static void startOnEventLoop(Channel channel, CloseWebSocketFrame frame, Duration timeout) {
        if (channel.attr(STATE).setIfAbsent(State.SERVER_STARTED) != null) {
            frame.release();
            return;
        }

        closeAfter(channel, timeout);
        channel.writeAndFlush(frame).addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
    }

    /**
     * Answers the close frame of the client and closes the connection once the answer is written.
     * If the closing already started, the connection is closed right away.
     *
     * @param context the context of the handler that received the frame.
     * @param frame   the close frame of the client.
     * @param timeout the time to wait for the answer to be written.
     * @return true if the client started the closing with this frame.
     */
    static boolean answer(ChannelHandlerContext context, CloseWebSocketFrame frame, Duration timeout) {
        Channel channel = context.channel();

        if (channel.attr(STATE).setIfAbsent(State.CLIENT_STARTED) != null) {
            context.close();
            return false;
        }

        // The echo is written behind everything already buffered, so a client that stopped reading never receives it
        channel.writeAndFlush(frame.retain()).addListener(ChannelFutureListener.CLOSE);
        closeAfter(channel, timeout);
        return true;
    }

    /**
     * Fails the connection after a protocol violation of the client (RFC 6455, section 7.1.7).
     * The client gets a close frame with the status, unless one was sent before.
     *
     * @param context the context of the handler that fails the connection.
     * @param status  the status of the close frame.
     * @param reason  the reason of the close frame.
     */
    static void fail(ChannelHandlerContext context, WebSocketCloseStatus status, String reason) {
        Channel channel = context.channel();

        // A close frame sent before, e.g. 1007 by the UTF-8 validator, closes the connection once it is written
        if (!isClosing(channel)) {
            sendAndClose(context, new CloseWebSocketFrame(status, reason));
        } else if (channel.attr(STATE).compareAndSet(State.SERVER_STARTED, State.SERVER_FAILED)) {
            // The connection was closing gracefully. Its close frame is already sent and the frames of a failed
            // connection are not read anymore, so nothing is left to wait for.
            context.close();
        }
    }

    /**
     * Sends a close frame, also when one was sent before, and closes the connection once it is written.
     *
     * @param context the context of the handler that closes the connection.
     * @param frame   the close frame to send.
     */
    static void sendAndClose(ChannelHandlerContext context, CloseWebSocketFrame frame) {
        context.writeAndFlush(frame).addListener(ChannelFutureListener.CLOSE);
    }

    /**
     * Records the status of an outgoing close frame and fails the connection
     * if neither {@link #start} nor {@link #answer} sent the frame (RFC 6455, section 7.1.7).
     *
     * @param channel the channel of the WebSocket connection.
     * @param frame   the outgoing close frame.
     * @param timeout the time after which a failed connection is closed.
     */
    static void handleOutgoingCloseFrame(Channel channel, CloseWebSocketFrame frame, Duration timeout) {
        if (channel.attr(CLOSE_INFO).setIfAbsent(CloseInfo.of(frame)) != null) {
            // A second close frame fails a connection the server was closing gracefully
            channel.attr(STATE).compareAndSet(State.SERVER_STARTED, State.SERVER_FAILED);
        } else if (channel.attr(STATE).setIfAbsent(State.SERVER_FAILED) == null) {
            // A client that stopped reading can delay the write forever.
            // start() and answer() schedule the timeout themselves.
            closeAfter(channel, timeout);
        }
    }

    /**
     * Sends a close frame and closes the transport without waiting for it to be written.
     *
     * @param channel the channel of the WebSocket connection.
     * @param frame   the close frame to send.
     */
    static void sendAndForceClose(Channel channel, CloseWebSocketFrame frame) {
        channel.writeAndFlush(frame);
        forceClose(channel);
    }

    /**
     * Closes the transport without a close frame.
     *
     * @param channel   the channel of the WebSocket connection.
     * @param closeInfo the status reported to the close handler, unless the connection was already closing.
     */
    static void forceClose(Channel channel, CloseInfo closeInfo) {
        channel.attr(CLOSE_INFO).setIfAbsent(closeInfo);
        forceClose(channel);
    }

    /**
     * Closes the connection after the timeout, unless it is closed before.
     * The client did not answer or read in time,
     * so the transport is closed without waiting for anything more to be written.
     *
     * @param channel the channel of the WebSocket connection.
     * @param timeout the time after which the connection is closed.
     */
    private static void closeAfter(Channel channel, Duration timeout) {
        ScheduledFuture<?> closeTimeout = channel.eventLoop()
            .schedule(() -> forceClose(channel), timeout.toNanos(), TimeUnit.NANOSECONDS);
        channel.closeFuture().addListener(ignored -> closeTimeout.cancel(false));
    }

    /**
     * Closes the transport right away. Closing through the pipeline would let the TLS handler wait up to three
     * seconds for its close_notify, which cannot leave a full write buffer of a client that does not read.
     *
     * @param channel the channel of the WebSocket connection.
     */
    private static void forceClose(Channel channel) {
        channel.unsafe().close(channel.voidPromise());
    }

    /**
     * Returns the status reported to the close handler,
     * 1006 if the connection was closed without a close frame (RFC 6455, section 7.1.5).
     */
    static CloseInfo closeInfo(Channel channel) {
        CloseInfo closeInfo = channel.attr(CLOSE_INFO).get();
        return closeInfo == null ? CloseInfo.of(WebSocketCloseStatus.ABNORMAL_CLOSURE) : closeInfo;
    }

    static boolean isClosing(Channel channel) {
        return channel.attr(STATE).get() != null;
    }

    /**
     * Whether the connection failed, so the frames the client still sends are dropped.
     */
    static boolean isFailed(Channel channel) {
        return channel.attr(STATE).get() == State.SERVER_FAILED;
    }

    /**
     * Whether a Ping still gets its Pong. The closing handshake the server started gracefully with {@link #start}
     * keeps answering until the client's close frame arrives (RFC 6455, section 5.5.2), while a failed connection
     * and a connection whose client sent its close frame send nothing more.
     *
     * @param channel the channel of the WebSocket connection.
     * @return true if a Ping is answered.
     */
    static boolean answersPings(Channel channel) {
        State state = channel.attr(STATE).get();
        return state == null || state == State.SERVER_STARTED;
    }
}
