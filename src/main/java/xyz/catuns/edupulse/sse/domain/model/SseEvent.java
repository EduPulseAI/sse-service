package xyz.catuns.edupulse.sse.domain.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import lombok.Data;
import xyz.catuns.edupulse.sse.domain.dto.EventType;

import java.util.UUID;

/**
 * Generic wrapper for all SSE events sent to clients.
 * Provides a consistent structure for different event types.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@Data
public class SseEvent {

    private final EventType eventType;
    private final String eventId;
    private final long timestamp;
    private final Object data;

    public SseEvent(EventType eventType, Object data) {
        this.eventType = eventType;
        this.eventId = UUID.randomUUID().toString();
        this.timestamp = System.currentTimeMillis();
        this.data = data;
    }

    public SseEvent(EventType eventType, String eventId, long timestamp, Object data) {
        this.eventType = eventType;
        this.eventId = eventId;
        this.timestamp = timestamp;
        this.data = data;
    }

}