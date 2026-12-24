package pl.mbaracz.pongwire;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;

/**
 * Drops the frames a client sends after the server failed the connection (RFC 6455, section 7.1.7).
 * Placed before the validators, which would answer every further violation with a close frame of its own.
 */
final class FailedConnectionFilter extends ChannelInboundHandlerAdapter {

    @Override
    public void channelRead(ChannelHandlerContext context, Object message) {
        if (message instanceof WebSocketFrame frame && ConnectionClosing.isFailed(context.channel())) {
            frame.release();
            return;
        }

        context.fireChannelRead(message);
    }
}
