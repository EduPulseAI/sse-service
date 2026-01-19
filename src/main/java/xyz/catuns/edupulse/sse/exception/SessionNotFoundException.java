package xyz.catuns.edupulse.sse.exception;

import lombok.Getter;
import xyz.catuns.edupulse.sse.domain.model.SessionKey;

import static xyz.catuns.edupulse.sse.exception.SseErrorCode.SESSION_NOT_FOUND;

/**
 * Exception thrown when attempting to access a session that doesn't exist.
 */
@Getter
public class SessionNotFoundException extends SseException {

    private final SessionKey sessionKey;

    public SessionNotFoundException(SessionKey sessionKey) {
        super(
                String.format("Session not found: studentId=%s, sessionId=%s",
                        sessionKey.studentId(),
                        sessionKey.sessionId()),
                SESSION_NOT_FOUND
        );
        this.sessionKey = sessionKey;
    }

    public SessionNotFoundException(SessionKey sessionKey, String message) {
        super(message, SESSION_NOT_FOUND);
        this.sessionKey = sessionKey;
    }

}