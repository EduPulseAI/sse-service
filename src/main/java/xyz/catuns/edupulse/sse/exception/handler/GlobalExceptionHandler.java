package xyz.catuns.edupulse.sse.exception.handler;

import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.context.request.WebRequest;
import xyz.catuns.edupulse.sse.exception.ConnectionLimitException;
import xyz.catuns.edupulse.sse.exception.EventDeliveryException;
import xyz.catuns.edupulse.sse.exception.SessionNotFoundException;
import xyz.catuns.edupulse.sse.exception.SseException;

import java.net.URI;

@ControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    /**
     * Handles SessionNotFoundException.
     * Returns 404 Not Found.
     */
    @ExceptionHandler(SessionNotFoundException.class)
    public ResponseEntity<ProblemDetail> handleSessionNotFoundException(
            SessionNotFoundException ex,
            WebRequest request
    ) {

        log.warn("Session not found: {}", ex.getMessage());

        ProblemDetail errorResponse = buildErrorResponse(HttpStatus.NOT_FOUND, ex, request);

        errorResponse.setProperty("sessionKey", ex.getSessionKey().toCacheKey());

        return ResponseEntity
                .status(HttpStatus.NOT_FOUND)
                .body(errorResponse);
    }

    /**
     * Handles ConnectionLimitException.
     * Returns 429 Too Many Requests.
     */
    @ExceptionHandler(ConnectionLimitException.class)
    public ResponseEntity<ProblemDetail> handleConnectionLimitException(
            ConnectionLimitException ex,
            WebRequest request
    ) {

        log.warn("Connection limit exceeded: {}", ex.getMessage());

        ProblemDetail errorResponse = buildErrorResponse(HttpStatus.TOO_MANY_REQUESTS, ex, request);

        errorResponse.setProperty("maxConnections", ex.getMaxConnections());
        errorResponse.setProperty("currentConnections", ex.getCurrentConnections());
        errorResponse.setProperty("sessionKey", ex.getSessionKey().toCacheKey());

        return ResponseEntity
                .status(HttpStatus.TOO_MANY_REQUESTS)
                .body(errorResponse);
    }

    /**
     * Handles EventDeliveryException.
     * Returns 500 Internal Server Error.
     */
    @ExceptionHandler(EventDeliveryException.class)
    public ResponseEntity<ProblemDetail> handleEventDeliveryException(
            EventDeliveryException ex,
            WebRequest request) {

        log.error("Event delivery failed: {}", ex.getMessage(), ex);

        ProblemDetail errorResponse = buildErrorResponse(HttpStatus.INTERNAL_SERVER_ERROR, ex, request);

        errorResponse.setProperty("eventId", ex.getEvent().getEventId());
        errorResponse.setProperty("eventType", ex.getEvent().getEventType());

        return ResponseEntity
                .status(errorResponse.getStatus())
                .body(errorResponse);
    }

    /**
     * Handles generic SseException.
     * Returns 500 Internal Server Error.
     */
    @ExceptionHandler(SseException.class)
    public ResponseEntity<ProblemDetail> handleSseException(
            SseException ex,
            WebRequest request
    ) {

        log.error("SSE exception occurred: {}", ex.getMessage(), ex);

        ProblemDetail errorResponse = buildErrorResponse(HttpStatus.INTERNAL_SERVER_ERROR, ex, request);

        return ResponseEntity
                .status(errorResponse.getStatus())
                .body(errorResponse);
    }

    private ProblemDetail buildErrorResponse(HttpStatus httpStatus, SseException ex, WebRequest request) {
        ProblemDetail pd = ProblemDetail.forStatusAndDetail(
                httpStatus,
                ex.getMessage()
        );
        pd.setTitle(ex.getCode().name());
        pd.setInstance(URI.create(request.getDescription(false)
                .replace("uri=", ""))
        );

        return pd;
    }

}
