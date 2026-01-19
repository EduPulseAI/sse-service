package xyz.catuns.edupulse.sse.exception.handler;

import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import xyz.catuns.edupulse.sse.domain.dto.ErrorEvent;
import xyz.catuns.edupulse.sse.domain.dto.EventType;
import xyz.catuns.edupulse.sse.domain.mapper.SseEventBuilder;
import xyz.catuns.edupulse.sse.domain.model.SseConnection;
import xyz.catuns.edupulse.sse.exception.SseErrorCode;

import static xyz.catuns.edupulse.sse.exception.SseErrorCode.*;

/**
 * Handles SSE-specific errors and sends error events to clients.
 */
@Component
@RequiredArgsConstructor
public class SseErrorHandler {

    private static final Logger log = LoggerFactory.getLogger(SseErrorHandler.class);

    private final SseEventBuilder eventBuilder;

    /**
     * Sends an error event to a specific SSE connection.
     */
    public void sendErrorEvent(SseConnection connection, SseErrorCode errorCode, String errorMessage) {
        try {
            ErrorEvent errorEvent = new ErrorEvent(errorCode, errorMessage);
            SseEmitter.SseEventBuilder event = eventBuilder.build(EventType.ERROR, errorEvent);

            connection.getEmitter().send(event);
            connection.recordEventSent();

            log.debug("Sent error event to connection {}: {} - {}",
                    connection.getConnectionId(), errorCode, errorMessage);

        } catch (Exception e) {
            log.error("Failed to send error event to connection {}",
                    connection.getConnectionId(), e);
        }
    }

    /**
     * Sends an error event to an SseEmitter directly.
     */
    public void sendErrorEvent(SseEmitter emitter, SseErrorCode errorCode, String errorMessage) {
        try {
            ErrorEvent errorEvent = new ErrorEvent(errorCode, errorMessage);
            SseEmitter.SseEventBuilder event = eventBuilder.build(EventType.ERROR, errorEvent);

            emitter.send(event);

            log.debug("Sent error event: {} - {}", errorCode, errorMessage);

        } catch (Exception e) {
            log.error("Failed to send error event", e);
        }
    }

    /**
     * Handles SseEmitter send failures.
     */
    public void handleSendFailure(SseConnection connection, Throwable throwable) {
        log.error("Failed to send event to connection {}: {}",
                connection.getConnectionId(),
                throwable.getMessage());

        // Attempt to send error event, then complete the emitter
        try {
            sendErrorEvent(connection, SEND_FAILURE, "Failed to send event to client");
        } catch (Exception e) {
            log.debug("Could not send error event after send failure", e);
        } finally {
            completeEmitter(connection.getEmitter());
        }
    }

    /**
     * Handles SseEmitter timeout.
     */
    public void handleTimeout(SseConnection connection) {
        log.info("SSE connection timeout for connection {}", connection.getConnectionId());

        try {
            sendErrorEvent(connection, TIMEOUT, "Connection timeout");
        } catch (Exception e) {
            log.debug("Could not send timeout error event", e);
        } finally {
            completeEmitter(connection.getEmitter());
        }
    }

    /**
     * Handles SseEmitter completion.
     */
    public void handleCompletion(SseConnection connection) {
        log.info("SSE connection completed for connection {} after {} events",
                connection.getConnectionId(),
                connection.getMetadata().getEventsSent());

        // No need to send events, connection is already complete
        // Just log the completion
    }

    /**
     * Handles SseEmitter general errors.
     */
    public void handleError(SseConnection connection, Throwable throwable) {
        log.error("SSE connection error for connection {}: {}",
                connection.getConnectionId(),
                throwable.getMessage(),
                throwable);

        try {
            sendErrorEvent(connection, CONNECTION_ERROR, "An error occurred with the connection");
        } catch (Exception e) {
            log.debug("Could not send connection error event", e);
        } finally {
            completeEmitter(connection.getEmitter());
        }
    }

    /**
     * Safely completes an SseEmitter.
     */
    public void completeEmitter(SseEmitter emitter) {
        try {
            emitter.complete();
            log.debug("Emitter completed successfully");
        } catch (Exception e) {
            log.debug("Error completing emitter (may already be complete)", e);
        }
    }

    /**
     * Safely completes an SseEmitter with an error.
     */
    public void completeEmitterWithError(SseEmitter emitter, Throwable throwable) {
        try {
            emitter.completeWithError(throwable);
            log.debug("Emitter completed with error");
        } catch (Exception e) {
            log.debug("Error completing emitter with error", e);
        }
    }

    /**
     * Creates a standardized error event.
     */
    public ErrorEvent createErrorEvent(SseErrorCode errorCode, String errorMessage) {
        return new ErrorEvent(errorCode, errorMessage);
    }

    /**
     * Creates an error event with additional details.
     */
//    public ErrorEvent createErrorEvent(SseErrorCode errorCode, String errorMessage, String details) {
//        return new ErrorEvent(errorCode, errorMessage, details);
//    }
}