package xyz.catuns.edupulse.sse.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import xyz.catuns.edupulse.sse.config.properties.SseProperties;
import xyz.catuns.edupulse.sse.domain.model.SessionKey;
import xyz.catuns.edupulse.sse.domain.model.SseConnection;

import java.util.List;

/**
 * Service for sending periodic heartbeat events to maintain SSE connections.
 * Also performs connection health monitoring and cleanup of stale connections.
 */
@Service
public class HeartbeatService {

    private static final Logger log = LoggerFactory.getLogger(HeartbeatService.class);

    private final SseProperties sseProperties;
    private final SseConnectionManager connectionManager;
    private final SseEmitterService emitterService;

    public HeartbeatService(
            SseProperties sseProperties,
            SseConnectionManager connectionManager,
            SseEmitterService emitterService) {
        this.sseProperties = sseProperties;
        this.connectionManager = connectionManager;
        this.emitterService = emitterService;
    }

    /**
     * Scheduled task to send heartbeat to all active connections.
     * Runs at the configured heartbeat interval.
     */
    @Scheduled(fixedDelayString = "${app.sse.heartbeat-interval}")
    public void sendHeartbeat() {
        List<SseConnection> allConnections = connectionManager.getAllConnections();

        if (allConnections.isEmpty()) {
            log.trace("No active SSE connections for heartbeat");
            return;
        }

        log.debug("Sending heartbeat to {} active connections", allConnections.size());

        emitterService.sendHeartbeatToAll(allConnections);
    }

    /**
     * Sends heartbeat to a specific session's connections.
     */
    public void sendHeartbeatToSession(SessionKey sessionKey) {
        List<SseConnection> connections = connectionManager.getConnections(sessionKey);

        if (connections.isEmpty()) {
            log.debug("No connections for session {} to send heartbeat", sessionKey.toCacheKey());
            return;
        }

        log.debug("Sending heartbeat to {} connections for session {}",
                connections.size(),
                sessionKey.toCacheKey());

        emitterService.sendHeartbeatToAll(connections);
    }

    /**
     * Sends heartbeat to a specific connection.
     */
    public void sendHeartbeatToConnection(SseConnection connection) {
        emitterService.sendHeartbeat(connection);
    }

    /**
     * Scheduled task to check connection health and remove stale connections.
     * Runs every minute.
     */
    @Scheduled(fixedRate = 60000) // Every 60 seconds
    public void checkConnectionHealth() {
        // Consider a connection stale if no events sent for 2x heartbeat interval
        long maxIdleSeconds = (sseProperties.getHeartbeatInterval() * 2) / 1000;

        int removedCount = connectionManager.removeStaleConnections(maxIdleSeconds);

        if (removedCount > 0) {
            log.info("Removed {} stale SSE connections (idle for >{}s)",
                    removedCount,
                    maxIdleSeconds);
        }
    }

    /**
     * Gets heartbeat configuration information.
     */
    public HeartbeatInfo getHeartbeatInfo() {
        return new HeartbeatInfo(
                sseProperties.getHeartbeatInterval(),
                connectionManager.getTotalConnectionCount(),
                connectionManager.getActiveSessionCount()
        );
    }

    /**
     * Manually triggers a heartbeat check (useful for testing).
     */
    public void triggerHeartbeat() {
        sendHeartbeat();
    }

    /**
     * Manually triggers connection health check (useful for testing).
     */
    public void triggerHealthCheck() {
        checkConnectionHealth();
    }

    /**
     * DTO for heartbeat information.
     */
    public record HeartbeatInfo(
            long heartbeatIntervalMs,
            int activeConnections,
            int activeSessions
    ) {
    }
}