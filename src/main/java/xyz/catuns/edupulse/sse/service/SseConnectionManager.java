package xyz.catuns.edupulse.sse.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import xyz.catuns.edupulse.sse.config.properties.SseProperties;
import xyz.catuns.edupulse.sse.domain.model.ConnectionMetadata;
import xyz.catuns.edupulse.sse.domain.model.SessionKey;
import xyz.catuns.edupulse.sse.domain.model.SseConnection;
import xyz.catuns.edupulse.sse.exception.ConnectionLimitException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Manages all active SSE connections.
 * Provides thread-safe operations for registering, unregistering, and querying connections.
 */
@Service
@Slf4j
public class SseConnectionManager {

    private final SseProperties sseProperties;

    // Map of SessionKey to List of SseConnections
    private final Map<SessionKey, List<SseConnection>> connections = new ConcurrentHashMap<>();

    public SseConnectionManager(SseProperties sseProperties) {
        this.sseProperties = sseProperties;
    }

    /**
     * Registers a new SSE connection for a session.
     * Enforces maximum connections per session.
     *
     * @throws ConnectionLimitException if max connections exceeded
     */
    public void registerConnection(SessionKey sessionKey, SseEmitter emitter, ConnectionMetadata metadata) {
        SseConnection connection = new SseConnection(sessionKey, emitter, metadata);

        connections.compute(sessionKey, (key, existingConnections) -> {
            List<SseConnection> connectionList = existingConnections != null
                    ? existingConnections
                    : new ArrayList<>();

            // Check connection limit
            if (connectionList.size() >= sseProperties.getMaxConnectionsPerSession()) {
                throw new ConnectionLimitException(
                        sessionKey,
                        connectionList.size(),
                        sseProperties.getMaxConnectionsPerSession()
                );
            }

            connectionList.add(connection);

            log.info("Registered SSE connection {} for session {} (total: {})",
                    connection.getConnectionId(),
                    sessionKey.toCacheKey(),
                    connectionList.size());

            return connectionList;
        });
    }

    /**
     * Unregisters an SSE connection.
     */
    public void unregisterConnection(SessionKey sessionKey, String connectionId) {
        connections.computeIfPresent(sessionKey, (key, connectionList) -> {
            boolean removed = connectionList.removeIf(
                    conn -> conn.getConnectionId().equals(connectionId)
            );

            if (removed) {
                log.info("Unregistered SSE connection {} for session {} (remaining: {})",
                        connectionId,
                        sessionKey.toCacheKey(),
                        connectionList.size());
            }

            // Remove the session entry if no more connections
            return connectionList.isEmpty() ? null : connectionList;
        });
    }

    /**
     * Unregisters an SSE connection by the connection object.
     */
    public void unregisterConnection(SseConnection connection) {
        unregisterConnection(connection.getSessionKey(), connection.getConnectionId());
    }

    /**
     * Gets all connections for a specific session.
     */
    public List<SseConnection> getConnections(SessionKey sessionKey) {
        List<SseConnection> sessionConnections = connections.get(sessionKey);
        return sessionConnections != null
                ? new ArrayList<>(sessionConnections)
                : new ArrayList<>();
    }

    /**
     * Checks if a session has any active connections.
     */
    public boolean hasConnections(SessionKey sessionKey) {
        List<SseConnection> sessionConnections = connections.get(sessionKey);
        return sessionConnections != null && !sessionConnections.isEmpty();
    }

    /**
     * Gets the count of active connections for a session.
     */
    public int getConnectionCount(SessionKey sessionKey) {
        List<SseConnection> sessionConnections = connections.get(sessionKey);
        return sessionConnections != null ? sessionConnections.size() : 0;
    }

    /**
     * Gets the total count of all active connections across all sessions.
     */
    public int getTotalConnectionCount() {
        return connections.values().stream()
                .mapToInt(List::size)
                .sum();
    }

    /**
     * Gets the count of active sessions.
     */
    public int getActiveSessionCount() {
        return connections.size();
    }

    /**
     * Gets all active session keys.
     */
    public List<SessionKey> getActiveSessions() {
        return new ArrayList<>(connections.keySet());
    }

    /**
     * Gets all connections across all sessions.
     */
    public List<SseConnection> getAllConnections() {
        return connections.values().stream()
                .flatMap(List::stream)
                .collect(Collectors.toList());
    }

    /**
     * Removes stale connections based on idle time.
     */
    public int removeStaleConnections(long maxIdleSeconds) {
        int removedCount = 0;

        for (Map.Entry<SessionKey, List<SseConnection>> entry : connections.entrySet()) {
            SessionKey sessionKey = entry.getKey();
            List<SseConnection> sessionConnections = entry.getValue();

            List<SseConnection> staleConnections = sessionConnections.stream()
                    .filter(conn -> conn.isStale(maxIdleSeconds))
                    .toList();

            for (SseConnection staleConnection : staleConnections) {
                log.warn("Removing stale connection {} for session {} (idle for {}s)",
                        staleConnection.getConnectionId(),
                        sessionKey.toCacheKey(),
                        staleConnection.getMetadata().getSecondsSinceLastEvent());

                unregisterConnection(staleConnection);
                staleConnection.getEmitter().complete();
                removedCount++;
            }
        }

        return removedCount;
    }

    /**
     * Clears all connections (for shutdown or testing).
     */
    public void clearAll() {
        int totalConnections = getTotalConnectionCount();

        connections.values().forEach(connectionList ->
                connectionList.forEach(conn -> conn.getEmitter().complete())
        );

        connections.clear();

        log.info("Cleared all SSE connections (total: {})", totalConnections);
    }

    /**
     * Gets connection statistics.
     */
    public Map<String, Object> getStatistics() {
        return Map.of(
                "totalConnections", getTotalConnectionCount(),
                "activeSessions", getActiveSessionCount(),
                "maxConnectionsPerSession", sseProperties.getMaxConnectionsPerSession()
        );
    }
}