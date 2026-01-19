package xyz.catuns.edupulse.sse.model.dto;

/**
 * Heartbeat event sent periodically to keep SSE connections alive.
 * Helps detect disconnections and maintain connection health.
 */
public class HeartbeatEvent {

    private final long timestamp;
    private final String message;
    private final int activeConnections;

    public HeartbeatEvent() {
        this.timestamp = System.currentTimeMillis();
        this.message = "keepalive";
        this.activeConnections = 0;
    }

    public HeartbeatEvent(int activeConnections) {
        this.timestamp = System.currentTimeMillis();
        this.message = "keepalive";
        this.activeConnections = activeConnections;
    }

    public HeartbeatEvent(long timestamp, String message, int activeConnections) {
        this.timestamp = timestamp;
        this.message = message;
        this.activeConnections = activeConnections;
    }

    // Getters

    public long getTimestamp() {
        return timestamp;
    }

    public String getMessage() {
        return message;
    }

    public int getActiveConnections() {
        return activeConnections;
    }

    @Override
    public String toString() {
        return "HeartbeatEvent{" +
                "timestamp=" + timestamp +
                ", message='" + message + '\'' +
                ", activeConnections=" + activeConnections +
                '}';
    }
}