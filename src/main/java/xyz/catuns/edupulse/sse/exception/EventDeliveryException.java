package xyz.catuns.edupulse.sse.exception;

import lombok.Getter;
import xyz.catuns.edupulse.sse.domain.model.SessionKey;
import xyz.catuns.edupulse.sse.domain.model.SseEvent;

import static xyz.catuns.edupulse.sse.exception.SseErrorCode.EVENT_DELIVERY_FAILED;

/**
 * Exception thrown when event delivery to SSE client fails.
 */
@Getter
public class EventDeliveryException extends SseException {

    private final SseEvent event;
    private final SessionKey sessionKey;

    public EventDeliveryException(SessionKey sessionKey, SseEvent event, Throwable cause) {
        super(
                String.format(
                        "Failed to deliver event %s (type: %s) to session %s",
                        event.getEventId(),
                        event.getEventType(),
                        sessionKey.toCacheKey()
                ),
                EVENT_DELIVERY_FAILED,
                cause
        );
        this.event = event;
        this.sessionKey = sessionKey;
    }

    public EventDeliveryException(SessionKey sessionKey, SseEvent event, String message) {
        super(message, EVENT_DELIVERY_FAILED);
        this.event = event;
        this.sessionKey = sessionKey;
    }
}