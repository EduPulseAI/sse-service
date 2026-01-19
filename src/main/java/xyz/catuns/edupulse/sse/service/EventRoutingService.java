package xyz.catuns.edupulse.sse.service;

import io.micrometer.core.instrument.Counter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import xyz.catuns.edupulse.common.messaging.events.EventEnvelope;
import xyz.catuns.edupulse.common.messaging.events.adapt.AdaptAction;
import xyz.catuns.edupulse.common.messaging.events.engagement.EngagementScore;
import xyz.catuns.edupulse.common.messaging.events.session.SessionEvent;
import xyz.catuns.edupulse.sse.domain.dto.EventType;
import xyz.catuns.edupulse.sse.domain.model.SessionKey;
import xyz.catuns.edupulse.sse.domain.model.SseConnection;
import xyz.catuns.edupulse.sse.domain.model.SseEvent;
import xyz.catuns.edupulse.sse.exception.EventDeliveryException;

import java.util.List;

/**
 * Service for routing Kafka events to appropriate SSE connections.
 * Filters events by studentId and sessionId, then delivers to matching connections.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class EventRoutingService {

    private final SseConnectionManager connectionManager;
    private final SseEmitterService emitterService;
    private final EventBufferService bufferService;
    private final Counter engagementEventCounter;
    private final Counter adaptActionEventCounter;

    /**
     * Routes an EngagementScore event to matching SSE connections.
     */
    public void routeEngagementEvent(EngagementScore engagementScore) {
        engagementEventCounter.increment();

        EventEnvelope envelope = engagementScore.getEnvelope();
        SessionKey sessionKey = extractSessionKey(envelope);

        log.debug("Routing engagement event {} for session {}",
                envelope.getId(),
                sessionKey.toCacheKey());

        SseEvent sseEvent = new SseEvent(EventType.ENGAGEMENT, engagementScore);
        routeToSession(sessionKey, sseEvent);
    }

    /**
     * Routes an AdaptAction event to matching SSE connections.
     */
    public void routeAdaptActionEvent(AdaptAction adaptAction) {
        adaptActionEventCounter.increment();

        EventEnvelope envelope = adaptAction.getEnvelope();
        SessionKey sessionKey = extractSessionKey(envelope);

        log.debug("Routing adapt action event {} for session {}",
                envelope.getId(),
                sessionKey.toCacheKey());

        SseEvent sseEvent = new SseEvent(EventType.ADAPT_ACTION, adaptAction);
        routeToSession(sessionKey, sseEvent);
    }

    /**
     * Routes an SSE event to all connections for a specific session.
     */
    public void routeToSession(SessionKey sessionKey, SseEvent event) {
        // Buffer the event for reconnection support
        bufferService.bufferEvent(sessionKey, event);

        // Get all connections for this session
        List<SseConnection> connections = connectionManager.getConnections(sessionKey);

        if (connections.isEmpty()) {
            log.debug("No active connections for session {}, event {} buffered only",
                    sessionKey.toCacheKey(),
                    event.getEventId());
            return;
        }

        // Send to all connections
        try {
            emitterService.sendToAll(connections, event);

            log.debug("Routed event {} to {} connections for session {}",
                    event.getEventId(),
                    connections.size(),
                    sessionKey.toCacheKey());

        } catch (EventDeliveryException e) {
            log.error("Failed to route event {} to session {}",
                    event.getEventId(),
                    sessionKey.toCacheKey(),
                    e);
        }
    }

    /**
     * Routes an event to a specific connection.
     */
    public void routeToConnection(SseConnection connection, SseEvent event) {
        try {
            emitterService.sendEvent(connection, event);

            log.debug("Routed event {} to connection {}",
                    event.getEventId(),
                    connection.getConnectionId());

        } catch (EventDeliveryException e) {
            log.error("Failed to route event {} to connection {}",
                    event.getEventId(),
                    connection.getConnectionId(),
                    e);
        }
    }

    /**
     * Extracts SessionKey from EventEnvelope.
     */
    private SessionKey extractSessionKey(EventEnvelope envelope) {
        return new SessionKey(
                envelope.getStudentId(),
                envelope.getSessionId()
        );
    }

    /**
     * Gets routing statistics.
     */
    public RoutingStatistics getStatistics() {
        return new RoutingStatistics(
                (long) engagementEventCounter.count(),
                (long) adaptActionEventCounter.count(),
                connectionManager.getTotalConnectionCount(),
                connectionManager.getActiveSessionCount()
        );
    }

    public void routeSessionEvent(SessionEvent sessionEvent) {
        EventEnvelope envelope = sessionEvent.getEnvelope();
        SessionKey sessionKey = extractSessionKey(envelope);

        log.debug("Routing session event {} for session {}",
                envelope.getId(),
                sessionKey.toCacheKey());

        SseEvent sseEvent = new SseEvent(EventType.HEARTBEAT, sessionEvent);
        routeToSession(sessionKey, sseEvent);
    }

    /**
     * DTO for routing statistics.
     */
    public record RoutingStatistics(
            long engagementEventsRouted,
            long adaptActionEventsRouted,
            int activeConnections,
            int activeSessions
    ) {
    }
}