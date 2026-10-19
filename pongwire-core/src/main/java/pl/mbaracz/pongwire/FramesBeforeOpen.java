package pl.mbaracz.pongwire;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.ReferenceCountUtil;

import java.util.ArrayList;
import java.util.List;

/**
 * Holds the frames a client sent before it got the 101 response, e.g. in the same read as its upgrade request.
 * Netty replaces the HTTP decoder with the WebSocket decoder as soon as the handshake starts, but installs the
 * compression decoder only once the response is written. Placed behind the WebSocket decoder and before the handlers
 * that validate and assemble frames, so a compressed frame is not rejected for the reserved bit it carries.
 * The server stops reading while the response is pending, so only the frames of one read are held.
 */
final class FramesBeforeOpen extends ChannelInboundHandlerAdapter {

    private List<Object> frames = new ArrayList<>();

    @Override
    public void channelRead(ChannelHandlerContext context, Object message) {
        frames.add(message);
    }

    /**
     * Removes this handler and passes the held frames to the handlers after it, like one read.
     * Must be called on the event loop, once the session is opened.
     *
     * @param context the context of this handler.
     */
    void replay(ChannelHandlerContext context) {
        List<Object> held = frames;
        frames = List.of();
        context.pipeline().remove(this);

        if (held.isEmpty()) {
            return;
        }

        // The context of a removed handler still leads to the handlers after it
        held.forEach(context::fireChannelRead);
        context.fireChannelReadComplete();
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext context) {
        // The connection closed before a session was opened
        frames.forEach(ReferenceCountUtil::release);
        frames = List.of();
    }
}
