package xyz.catuns.edupulse.sse.domain.model;

import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Objects;

/**
 * Represents a single Server-Sent Events connection.
 * Wraps the SseEmitter with session information and metadata.
 */
public class SseConnection {

    private final SessionKey sessionKey;
    private final SseEmitter emitter;
    private final ConnectionMetadata metadata;

    public SseConnection(SessionKey sessionKey, SseEmitter emitter, ConnectionMetadata metadata) {
        this.sessionKey = Objects.requireNonNull(sessionKey, "sessionKey cannot be null");
        this.emitter = Objects.requireNonNull(emitter, "emitter cannot be null");
        this.metadata = Objects.requireNonNull(metadata, "metadata cannot be null");
    }

    /**
     * Records that an event was sent through this connection.
     */
    public void recordEventSent() {
        metadata.recordEventSent();
    }

    /**
     * Checks if this connection is stale based on idle time.
     */
    public boolean isStale(long maxIdleSeconds) {
        return metadata.isStale(maxIdleSeconds);
    }

    /**
     * Gets the unique connection identifier.
     */
    public String getConnectionId() {
        return metadata.getConnectionId();
    }

    // Getters

    public SessionKey getSessionKey() {
        return sessionKey;
    }

    public SseEmitter getEmitter() {
        return emitter;
    }

    public ConnectionMetadata getMetadata() {
        return metadata;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SseConnection that = (SseConnection) o;
        return Objects.equals(metadata.getConnectionId(), that.metadata.getConnectionId());
    }

    @Override
    public int hashCode() {
        return Objects.hash(metadata.getConnectionId());
    }

    @Override
    public String toString() {
        return "SseConnection{" +
                "sessionKey=" + sessionKey +
                ", metadata=" + metadata +
                '}';
    }
}