package xyz.catuns.edupulse.sse.controller;

import io.micrometer.core.instrument.Counter;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import xyz.catuns.edupulse.sse.config.MetricsConfig;
import xyz.catuns.edupulse.sse.config.properties.SseProperties;
import xyz.catuns.edupulse.sse.domain.model.*;
import xyz.catuns.edupulse.sse.exception.ConnectionLimitException;
import xyz.catuns.edupulse.sse.exception.handler.SseErrorHandler;
import xyz.catuns.edupulse.sse.service.EventBufferService;
import xyz.catuns.edupulse.sse.service.SseConnectionManager;
import xyz.catuns.edupulse.sse.service.SseEmitterService;
import xyz.catuns.edupulse.sse.util.SessionKeyGenerator;

import java.util.List;
import java.util.UUID;

@RequiredArgsConstructor
@RestController
@RequestMapping("/sse")
@Tag(name = "SSE")
@Slf4j
public class SseController {

    private final SseConnectionManager connectionManager;
    private final SseEmitterService emitterService;
    private final EventBufferService bufferService;
    private final SseErrorHandler errorHandler;
    private final MetricsConfig metricsConfig;
    private final SseProperties sseProperties;
    private final Counter sseErrorCounter;

    /**
     * Main SSE endpoint for streaming events to clients.
     *
     * @param studentId Student identifier
     * @param sessionId Learning session identifier
     * @param lastEventId Optional last event ID for reconnection support
     * @param request HTTP request for extracting client metadata
     * @return SseEmitter for streaming events
     */
    @GetMapping(
            value = "/student/{studentId}/session/{sessionId}",
            produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public SseEmitter streamEvents(
            @PathVariable String studentId,
            @PathVariable String sessionId,
            @RequestHeader(value = "Last-Event-ID", required = false) String lastEventId,
            HttpServletRequest request
    ) {

        // Validate and create session key
        SessionKey sessionKey = SessionKeyGenerator.createKey(studentId, sessionId);

        log.info("SSE connection request for session {} (lastEventId: {})",
                sessionKey.toCacheKey(),
                lastEventId != null ? lastEventId : "none");

        // Create connection metadata
        String connectionId = UUID.randomUUID().toString();
        String userAgent = request.getHeader("User-Agent");
        String ipAddress = getClientIpAddress(request);

        ConnectionMetadata metadata = new ConnectionMetadata(connectionId, userAgent, ipAddress);

        // Create SSE emitter
        SseEmitter emitter = emitterService.createEmitter();

        // Register connection (will throw ConnectionLimitException if limit exceeded)
        try {
            connectionManager.registerConnection(sessionKey, emitter, metadata);
            metricsConfig.incrementActiveSseConnections();
        } catch (ConnectionLimitException e) {
            log.warn("Connection limit exceeded for session {}", sessionKey.toCacheKey());
            emitter.completeWithError(e);
            throw e;
        }

        SseConnection connection = new SseConnection(sessionKey, emitter, metadata);

        // Setup emitter callbacks
        setupEmitterCallbacks(connection);

        // Send connection established event
        try {
            emitterService.sendConnectionEstablishedEvent(connection);
        } catch (Exception e) {
            log.error("Failed to send connection established event", e);
        }

        // Handle reconnection - send buffered events if lastEventId provided
        if (lastEventId != null && !lastEventId.isBlank() && sseProperties.isEnableBuffering()) {
            handleReconnection(connection, lastEventId);
        }

        log.info("SSE connection established: connectionId={}, session={}, activeConnections={}",
                connectionId,
                sessionKey.toCacheKey(),
                metricsConfig.getActiveSseConnections());

        return emitter;
    }

    @GetMapping("/health")
    public SseHealthResponse health() {
        return new SseHealthResponse(
                "UP",
                connectionManager.getTotalConnectionCount(),
                connectionManager.getActiveSessionCount(),
                sseProperties.getMaxConnectionsPerSession()
        );
    }

    @GetMapping("/stats")
    public SseStatsResponse stats() {
        return new SseStatsResponse(
                connectionManager.getTotalConnectionCount(),
                connectionManager.getActiveSessionCount(),
                metricsConfig.getActiveSseConnections(),
                bufferService.getStatistics()
        );
    }

    private void handleReconnection(SseConnection connection, String lastEventId) {
        try {
            List<SseEvent> bufferedEvents = bufferService.getBufferedEvents(
                    connection.getSessionKey(),
                    lastEventId
            );

            if (!bufferedEvents.isEmpty()) {
                log.info("Sending {} buffered events to reconnected client: connectionId={}",
                        bufferedEvents.size(),
                        connection.getConnectionId());

                for (SseEvent event : bufferedEvents) {
                    emitterService.sendEvent(connection, event);
                }
            } else {
                log.debug("No buffered events to send for reconnection: connectionId={}",
                        connection.getConnectionId());
            }
        } catch (Exception e) {
            log.error("Failed to send buffered events on reconnection: connectionId={}",
                    connection.getConnectionId(),
                    e);
        }
    }

    private void setupEmitterCallbacks(SseConnection connection) {
        SseEmitter emitter = connection.getEmitter();
        SessionKey sessionKey = connection.getSessionKey();
        String connectionId = connection.getConnectionId();

        // On completion (normal close)
        emitter.onCompletion(() -> {
            log.info("SSE connection completed: connectionId={}, session={}",
                    connectionId,
                    sessionKey.toCacheKey());

            connectionManager.unregisterConnection(connection);
            metricsConfig.decrementActiveSseConnections();
            errorHandler.handleCompletion(connection);
        });

        // On timeout
        emitter.onTimeout(() -> {
            log.warn("SSE connection timeout: connectionId={}, session={}",
                    connectionId,
                    sessionKey.toCacheKey());

//            todo: sseErrorCounter.increment();
            connectionManager.unregisterConnection(connection);
            metricsConfig.decrementActiveSseConnections();
            errorHandler.handleTimeout(connection);
        });

        // On error
        emitter.onError(throwable -> {
            log.error("SSE connection error: connectionId={}, session={}, error={}",
                    connectionId,
                    sessionKey.toCacheKey(),
                    throwable.getMessage());

            sseErrorCounter.increment();
            connectionManager.unregisterConnection(connection);
            metricsConfig.decrementActiveSseConnections();
            errorHandler.handleError(connection, throwable);
        });
    }

    private String getClientIpAddress(HttpServletRequest request) {
        String xForwardedFor = request.getHeader("X-Forwarded-For");
        if (xForwardedFor != null && !xForwardedFor.isEmpty()) {
            // Take the first IP in the chain
            return xForwardedFor.split(",")[0].trim();
        }

        String xRealIp = request.getHeader("X-Real-IP");
        if (xRealIp != null && !xRealIp.isEmpty()) {
            return xRealIp;
        }

        return request.getRemoteAddr();
    }
}
