package pl.mbaracz.pongwire;

import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketCloseStatus;

/**
 * Close status reported to the close handler of a session.
 *
 * @param code   the close status code.
 * @param reason the close reason.
 */
record CloseInfo(int code, String reason) {

    static CloseInfo of(WebSocketCloseStatus status) {
        return new CloseInfo(status.code(), status.reasonText());
    }

    /**
     * Returns the status of a close frame, 1005 if it carries no status code (RFC 6455, section 7.1.5).
     */
    static CloseInfo of(CloseWebSocketFrame frame) {
        int code = frame.statusCode() == -1 ? WebSocketCloseStatus.EMPTY.code() : frame.statusCode();
        return new CloseInfo(code, frame.reasonText());
    }
}
