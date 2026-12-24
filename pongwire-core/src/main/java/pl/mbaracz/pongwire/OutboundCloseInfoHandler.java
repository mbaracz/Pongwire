package pl.mbaracz.pongwire;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;

import java.time.Duration;

/**
 * Reports every outgoing close frame to {@link ConnectionClosing} before the WebSocket encoder consumes it,
 * also the ones Netty's validators write.
 */
final class OutboundCloseInfoHandler extends ChannelOutboundHandlerAdapter {

    private final Duration closeTimeout;

    OutboundCloseInfoHandler(Duration closeTimeout) {
        this.closeTimeout = closeTimeout;
    }

    @Override
    public void write(ChannelHandlerContext context, Object message, ChannelPromise promise) {
        if (message instanceof CloseWebSocketFrame frame) {
            ConnectionClosing.handleOutgoingCloseFrame(context.channel(), frame, closeTimeout);
        }

        context.write(message, promise);
    }
}
