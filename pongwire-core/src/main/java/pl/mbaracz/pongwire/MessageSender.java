package pl.mbaracz.pongwire;

import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;

import java.util.function.Supplier;

/**
 * Sends messages to the client of a session.
 */
@FunctionalInterface
interface MessageSender {

    /**
     * Sends a message.
     *
     * @param payload supplies the encoded message, not called for a message that is refused.
     * @param context the context of the session.
     * @return the future of the write, failed if the message is refused or cannot be encoded.
     */
    ChannelFuture send(Supplier<byte[]> payload, ChannelHandlerContext context);
}
