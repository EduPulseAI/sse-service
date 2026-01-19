package xyz.catuns.edupulse.sse.domain.model;

import java.time.Instant;

/**
 * Metadata associated with an SSE connection.
 * Tracks connection health, activity, and client information.
 */
public class ConnectionMetadata {

    private final Instant connectedAt;
    private Instant lastEventSentAt;
    private int eventsSent;
    private final String userAgent;
    private final String ipAddress;
    private final String connectionId;

    public ConnectionMetadata(String connectionId, String userAgent, String ipAddress) {
        this.connectionId = connectionId;
        this.connectedAt = Instant.now();
        this.lastEventSentAt = Instant.now();
        this.eventsSent = 0;
        this.userAgent = userAgent;
        this.ipAddress = ipAddress;
    }

    /**
     * Updates metadata when an event is sent.
     */
    public void recordEventSent() {
        this.lastEventSentAt = Instant.now();
        this.eventsSent++;
    }

    /**
     * Calculates connection age in seconds.
     */
    public long getConnectionAgeSeconds() {
        return Instant.now().getEpochSecond() - connectedAt.getEpochSecond();
    }

    /**
     * Calculates seconds since last event was sent.
     */
    public long getSecondsSinceLastEvent() {
        return Instant.now().getEpochSecond() - lastEventSentAt.getEpochSecond();
    }

    /**
     * Checks if connection appears stale (no events sent recently).
     */
    public boolean isStale(long maxIdleSeconds) {
        return getSecondsSinceLastEvent() > maxIdleSeconds;
    }

    // Getters

    public Instant getConnectedAt() {
        return connectedAt;
    }

    public Instant getLastEventSentAt() {
        return lastEventSentAt;
    }

    public int getEventsSent() {
        return eventsSent;
    }

    public String getUserAgent() {
        return userAgent;
    }

    public String getIpAddress() {
        return ipAddress;
    }

    public String getConnectionId() {
        return connectionId;
    }

    @Override
    public String toString() {
        return "ConnectionMetadata{" +
                "connectionId='" + connectionId + '\'' +
                ", connectedAt=" + connectedAt +
                ", lastEventSentAt=" + lastEventSentAt +
                ", eventsSent=" + eventsSent +
                ", connectionAgeSeconds=" + getConnectionAgeSeconds() +
                ", userAgent='" + userAgent + '\'' +
                ", ipAddress='" + ipAddress + '\'' +
                '}';
    }
}