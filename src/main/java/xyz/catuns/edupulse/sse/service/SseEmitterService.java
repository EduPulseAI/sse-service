package xyz.catuns.edupulse.sse.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import xyz.catuns.edupulse.sse.config.MetricsConfig;
import xyz.catuns.edupulse.sse.config.properties.SseProperties;
import xyz.catuns.edupulse.sse.domain.dto.EventType;
import xyz.catuns.edupulse.sse.domain.mapper.SseEventBuilder;
import xyz.catuns.edupulse.sse.domain.model.SseConnection;
import xyz.catuns.edupulse.sse.domain.model.SseEvent;
import xyz.catuns.edupulse.sse.exception.EventDeliveryException;
import xyz.catuns.edupulse.sse.exception.handler.SseErrorHandler;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

/**
 * Service for managing SseEmitter lifecycle and sending events.
 */
@Service
@RequiredArgsConstructor
public class SseEmitterService {

    private static final Logger log = LoggerFactory.getLogger(SseEmitterService.class);

    private final SseProperties sseProperties;
    private final SseEventBuilder eventBuilder;
    private final SseErrorHandler errorHandler;
    private final Timer sseDeliveryTimer;
    private final Counter sseErrorCounter;
    private final MetricsConfig metricsConfig;

    /**
     * Creates a new SseEmitter with configured timeout.
     */
    public SseEmitter createEmitter() {
        long timeout = sseProperties.getConnectionTimeout();
        SseEmitter emitter = new SseEmitter(timeout);

        log.debug("Created new SseEmitter with timeout: {}ms", timeout);

        return emitter;
    }

    /**
     * Sends an SseEvent to a specific connection.
     */
    public void sendEvent(SseConnection connection, SseEvent event) {
        sseDeliveryTimer.record(() -> {
            try {
                SseEmitter.SseEventBuilder sseEventBuilder = eventBuilder.build(event);
                connection.getEmitter().send(sseEventBuilder);
                connection.recordEventSent();

                log.debug("Sent event {} (type: {}) to connection {}",
                        event.getEventId(),
                        event.getEventType(),
                        connection.getConnectionId());

            } catch (IOException e) {
                sseErrorCounter.increment();
                log.error("Failed to send event {} to connection {}",
                        event.getEventId(),
                        connection.getConnectionId(),
                        e);

                errorHandler.handleSendFailure(connection, e);

                throw new EventDeliveryException(
                        connection.getSessionKey(),
                        event,
                        e
                );
            }
        });
    }

    /**
     * Sends an event to all connections in a list.
     */
    public void sendToAll(List<SseConnection> connections, SseEvent event) {
        if (connections == null || connections.isEmpty()) {
            log.debug("No connections to send event {} to", event.getEventId());
            return;
        }

        log.debug("Sending event {} to {} connections", event.getEventId(), connections.size());

        int successCount = 0;
        int failureCount = 0;

        for (SseConnection connection : connections) {
            try {
                sendEvent(connection, event);
                successCount++;
            } catch (EventDeliveryException e) {
                failureCount++;
                // Error already logged in sendEvent
            }
        }

        log.debug("Event {} delivery complete: {} succeeded, {} failed",
                event.getEventId(), successCount, failureCount);
    }

    /**
     * Sends a simple event with event type and data.
     */
    public void sendSimpleEvent(SseConnection connection, EventType eventType, Object data) {
        SseEvent event = new SseEvent(eventType, data);
        sendEvent(connection, event);
    }

    /**
     * Sends a connection established event.
     */
    public void sendConnectionEstablishedEvent(SseConnection connection) {
        try {
            SseEvent event = new SseEvent(
                    EventType.CONNECTED,
                    createConnectionInfo(connection)
            );

            sendEvent(connection, event);

            log.info("Sent connection established event to {}", connection.getConnectionId());

        } catch (Exception e) {
            log.warn("Failed to send connection established event", e);
        }
    }

    /**
     * Completes an emitter gracefully.
     */
    public void completeEmitter(SseEmitter emitter) {
        try {
            emitter.complete();
            metricsConfig.decrementActiveSseConnections();
            log.debug("Emitter completed successfully");
        } catch (Exception e) {
            log.debug("Error completing emitter (may already be complete)", e);
        }
    }

    /**
     * Completes a connection gracefully.
     */
    public void completeConnection(SseConnection connection) {
        completeEmitter(connection.getEmitter());
        log.info("Completed connection {} after {} events",
                connection.getConnectionId(),
                connection.getMetadata().getEventsSent());
    }

    /**
     * Sends a heartbeat to a specific connection.
     */
    public void sendHeartbeat(SseConnection connection) {
        try {
            SseEmitter.SseEventBuilder heartbeat = eventBuilder.buildHeartbeat();
            connection.getEmitter().send(heartbeat);
            connection.recordEventSent();

            log.trace("Sent heartbeat to connection {}", connection.getConnectionId());

        } catch (IOException e) {
            log.warn("Failed to send heartbeat to connection {}, completing connection",
                    connection.getConnectionId());
            errorHandler.handleSendFailure(connection, e);
        }
    }

    /**
     * Sends heartbeats to all connections in a list.
     */
    public void sendHeartbeatToAll(List<SseConnection> connections) {
        if (connections == null || connections.isEmpty()) {
            return;
        }

        log.debug("Sending heartbeat to {} connections", connections.size());

        connections.forEach(this::sendHeartbeat);
    }

    /**
     * Creates connection info for the connected event.
     */
    private ConnectionInfo createConnectionInfo(SseConnection connection) {
        return new ConnectionInfo(
                connection.getConnectionId(),
                connection.getSessionKey().studentId(),
                connection.getSessionKey().sessionId(),
                connection.getMetadata().getConnectedAt().toEpochMilli()
        );
    }

    /**
     * Simple DTO for connection info.
     */
    private record ConnectionInfo(
            String connectionId,
            UUID studentId,
            UUID sessionId,
            long connectedAt
    ) {
    }
}