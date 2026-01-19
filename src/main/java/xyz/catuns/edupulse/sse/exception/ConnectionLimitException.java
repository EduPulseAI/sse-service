package xyz.catuns.edupulse.sse.exception;

import lombok.Getter;
import xyz.catuns.edupulse.sse.domain.model.SessionKey;

import static xyz.catuns.edupulse.sse.exception.SseErrorCode.CONNECTION_LIMIT_EXCEEDED;

@Getter
public class ConnectionLimitException extends SseException {
    private final int maxConnections;
    private final SessionKey sessionKey;
    private final int currentConnections;

    public ConnectionLimitException(SessionKey sessionKey, int currentConnections, int maxConnections) {
        super(
                String.format(
                        "Connection limit exceeded for session %s. Current: %d, Max: %d",
                        sessionKey.toCacheKey(),
                        currentConnections,
                        maxConnections
                ),
                CONNECTION_LIMIT_EXCEEDED
        );
        this.sessionKey = sessionKey;
        this.currentConnections = currentConnections;
        this.maxConnections = maxConnections;
    }
}
