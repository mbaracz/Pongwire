package pl.mbaracz.pongwire;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundBuffer;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import pl.mbaracz.pongwire.configuration.WebSocketServerConfiguration;

import java.time.Duration;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * The heartbeat, idle and unwritable deadlines of one opened session.
 * Every method runs on the event loop of the session's channel.
 */
final class SessionTimeouts {

    private final WebSocketServer<?, ?> webSocketServer;

    // Pending close of the connection after a heartbeat ping, cancelled only by a pong
    private ScheduledFuture<?> heartbeatTimeout;

    // Pending close when no application message is received for the configured time
    private ScheduledFuture<?> idleTimeout;
    private long lastActivityNanos;

    // Pending close of a connection whose write buffer does not drain, cancelled when it becomes writable again,
    // and the pending bytes when it was scheduled, so a slowly draining buffer starts a new timeout
    private ScheduledFuture<?> unwritableTimeout;
    private long unwritablePendingBytes;

    SessionTimeouts(WebSocketServer<?, ?> webSocketServer) {
        this.webSocketServer = webSocketServer;
    }

    /**
     * Starts the deadlines of a session that was just opened.
     *
     * @param channel the channel of the session.
     */
    void start(Channel channel) {
        // The channel may already be unwritable, with no later writability change to start the timeout
        writabilityChanged(channel);
        messageReceived(channel);
        addHeartbeat(channel);
    }

    /**
     * Cancels every pending deadline.
     */
    void cancel() {
        cancelHeartbeatTimeout();
        cancelUnwritableTimeout();

        if (idleTimeout != null) {
            idleTimeout.cancel(false);
            idleTimeout = null;
        }
    }

    /**
     * Cancels the pending close after a heartbeat ping, if any.
     */
    void pongReceived() {
        cancelHeartbeatTimeout();
    }

    /**
     * Restarts the timeout that tracks application-level inactivity.
     * Only successfully decoded text and binary messages call this method after the session is opened.
     * It only records the time, and the pending task checks it when it fires, like Netty's IdleStateHandler.
     *
     * @param channel the channel of the session.
     */
    void messageReceived(Channel channel) {
        Duration timeout = webSocketServer.getConfiguration().getIdleTimeout();

        if (timeout == null) {
            return;
        }

        lastActivityNanos = channel.eventLoop().ticker().nanoTime();

        if (idleTimeout == null) {
            scheduleIdleTimeout(channel, timeout.toNanos());
        }
    }

    /**
     * Closes the connection once it stays unwritable for the configured time and cancels that close
     * as soon as it is writable again.
     *
     * @param channel the channel of the WebSocket connection.
     */
    void writabilityChanged(Channel channel) {
        Duration timeout = webSocketServer.getConfiguration().getUnwritableTimeout();

        if (timeout == null) {
            return;
        }

        if (channel.isWritable()) {
            cancelUnwritableTimeout();
        } else if (unwritableTimeout == null) {
            scheduleUnwritableTimeout(channel, timeout);
        }
    }

    /**
     * Starts the heartbeat and idle deadlines again after the server resumed reading.
     * The client's Pong and messages waited unread meanwhile, so a deadline firing right after the resume
     * would close a healthy client.
     *
     * @param channel the channel of the session.
     */
    void readingResumed(Channel channel) {
        if (heartbeatTimeout != null) {
            cancelHeartbeatTimeout();
            scheduleHeartbeatTimeout(channel, webSocketServer.getConfiguration().getHeartbeatTimeout());
        }
        messageReceived(channel);
    }

    /**
     * Pings the client whenever nothing was received for the heartbeat interval.
     *
     * @param channel the channel of the opened WebSocket connection.
     */
    private void addHeartbeat(Channel channel) {
        WebSocketServerConfiguration<?> configuration = webSocketServer.getConfiguration();
        Duration interval = configuration.getHeartbeatInterval();

        if (interval == null) {
            return;
        }

        Duration timeout = configuration.getHeartbeatTimeout();

        // First in the pipeline, so every read delays the ping, also fragments of a message
        channel.pipeline().addFirst(new IdleStateHandler(interval.toNanos(), 0, 0, TimeUnit.NANOSECONDS) {
            @Override
            protected void channelIdle(ChannelHandlerContext context, IdleStateEvent event) {
                sendHeartbeatPing(context.channel(), timeout);
            }
        });
    }

    /**
     * Pings the client and closes the connection unless a pong arrives within the timeout.
     * Other messages do not answer the ping.
     *
     * @param channel the channel of the WebSocket connection.
     * @param timeout the time to wait for the pong.
     */
    private void sendHeartbeatPing(Channel channel, Duration timeout) {
        // Behind a full write buffer the Pong could not come back in time, and the ping would only add to the buffer.
        // While the server stopped reading for its pending callbacks, the Pong would not be read either,
        // and after a close frame was sent the closing handshake has its own timeout.
        if (!channel.isWritable() || !channel.config().isAutoRead() || ClosingHandshake.isClosing(channel)) {
            return;
        }

        // Written from the tail of the pipeline, so the frame passes the WebSocket encoder
        channel.writeAndFlush(new PingWebSocketFrame());

        // Keep the deadline of an earlier ping that was not answered yet
        if (heartbeatTimeout == null) {
            scheduleHeartbeatTimeout(channel, timeout);
        }
    }

    /**
     * Closes the connection if the Pong does not arrive within the timeout. While the server stopped reading for its
     * pending callbacks, the Pong cannot arrive, so the deadline starts again instead.
     *
     * @param channel the channel of the WebSocket connection.
     * @param timeout the time to wait for the Pong.
     */
    private void scheduleHeartbeatTimeout(Channel channel, Duration timeout) {
        heartbeatTimeout = channel.eventLoop().schedule(() -> {
            if (channel.config().isAutoRead()) {
                closeOnHeartbeatTimeout(channel);
            } else {
                scheduleHeartbeatTimeout(channel, timeout);
            }
        }, timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    private void cancelHeartbeatTimeout() {
        if (heartbeatTimeout != null) {
            heartbeatTimeout.cancel(false);
            heartbeatTimeout = null;
        }
    }

    /**
     * Closes a connection whose heartbeat ping was not answered in time.
     *
     * @param channel the channel of the WebSocket connection.
     */
    private static void closeOnHeartbeatTimeout(Channel channel) {
        // A closed connection keeps the status it was closed with, and a closing one waits for its closing handshake
        if (!channel.isActive() || ClosingHandshake.isClosing(channel)) {
            return;
        }

        CloseInfo closeInfo = new CloseInfo(WebSocketCloseStatus.ENDPOINT_UNAVAILABLE.code(), "Heartbeat timeout");

        // The client may not read anymore, so close without waiting for the close frame to be written
        channel.attr(CloseInfo.KEY).setIfAbsent(closeInfo);
        channel.writeAndFlush(new CloseWebSocketFrame(closeInfo.code(), closeInfo.reason()));
        ClosingHandshake.forceClose(channel);
    }

    private void scheduleIdleTimeout(Channel channel, long delayNanos) {
        idleTimeout = channel.eventLoop().schedule(() -> closeOnIdleTimeout(channel), delayNanos, TimeUnit.NANOSECONDS);
    }

    /**
     * Closes a session that received no application message before its idle timeout elapsed.
     *
     * @param channel the channel of the session.
     */
    private void closeOnIdleTimeout(Channel channel) {
        idleTimeout = null;

        // The task may run after the socket closed, before the deadlines were cancelled
        if (!channel.isActive()) {
            return;
        }

        // The client's messages wait unread while the server stopped reading for its pending callbacks
        if (!channel.config().isAutoRead()) {
            messageReceived(channel);
            return;
        }

        long timeout = webSocketServer.getConfiguration().getIdleTimeout().toNanos();
        long remaining = timeout - (channel.eventLoop().ticker().nanoTime() - lastActivityNanos);

        if (remaining > 0) {
            scheduleIdleTimeout(channel, remaining);
            return;
        }

        Duration closeTimeout = webSocketServer.getConfiguration().getCloseTimeout();
        ClosingHandshake.start(
            channel,
            new CloseWebSocketFrame(WebSocketCloseStatus.ENDPOINT_UNAVAILABLE.code(), "Idle timeout"),
            closeTimeout
        );
    }

    /**
     * Closes the connection if its write buffer does not drain within the timeout.
     * A buffer that shrank meanwhile, e.g. while a slow client reads a large message, starts a new timeout instead.
     *
     * @param channel the channel of the WebSocket connection.
     * @param timeout the time the buffer may not drain.
     */
    private void scheduleUnwritableTimeout(Channel channel, Duration timeout) {
        unwritablePendingBytes = pendingWriteBytes(channel);
        unwritableTimeout = channel.eventLoop().schedule(() -> {
            if (pendingWriteBytes(channel) < unwritablePendingBytes) {
                scheduleUnwritableTimeout(channel, timeout);
            } else {
                closeUnwritable(channel);
            }
        }, timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * Returns the bytes still to be written, counting the part of the current message the transport already took.
     * A large message leaves the pending total unchanged until it is written completely, so without its progress a
     * slow client reading it over several timeouts would be closed although the buffer drains.
     */
    private static long pendingWriteBytes(Channel channel) {
        ChannelOutboundBuffer buffer = channel.unsafe().outboundBuffer();
        return buffer == null ? 0 : buffer.totalPendingWriteBytes() - buffer.currentProgress();
    }

    private void cancelUnwritableTimeout() {
        if (unwritableTimeout != null) {
            unwritableTimeout.cancel(false);
            unwritableTimeout = null;
        }
    }

    /**
     * Closes a connection that stayed unwritable for too long. Its write buffer is full,
     * so no close frame is sent and the closure is reported as abnormal.
     *
     * @param channel the channel of the WebSocket connection.
     */
    private static void closeUnwritable(Channel channel) {
        // The task may run after the socket closed, before the deadlines were cancelled
        if (!channel.isActive()) {
            return;
        }

        CloseInfo closeInfo = new CloseInfo(WebSocketCloseStatus.ABNORMAL_CLOSURE.code(), "Unwritable timeout");

        channel.attr(CloseInfo.KEY).setIfAbsent(closeInfo);
        ClosingHandshake.forceClose(channel);
    }
}
