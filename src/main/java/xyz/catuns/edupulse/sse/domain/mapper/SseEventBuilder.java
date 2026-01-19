package xyz.catuns.edupulse.sse.domain.mapper;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.mapstruct.Mapper;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import xyz.catuns.edupulse.sse.domain.dto.EventType;
import xyz.catuns.edupulse.sse.domain.model.SseEvent;

import static org.mapstruct.InjectionStrategy.CONSTRUCTOR;
import static org.mapstruct.MappingConstants.ComponentModel.SPRING;
import static org.mapstruct.ReportingPolicy.IGNORE;

@Mapper(
        componentModel = SPRING,
        injectionStrategy = CONSTRUCTOR,
        unmappedTargetPolicy = IGNORE)
@Slf4j
public abstract class SseEventBuilder {

    private final ObjectMapper objectMapper;

    public SseEventBuilder(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /**
     * Builds an SSE event from an SseEvent wrapper.
     * Returns a Spring SseEmitter.SseEventBuilder ready to be sent.
     */
    public SseEmitter.SseEventBuilder build(SseEvent event) {
        try {
            String jsonData = objectMapper.writeValueAsString(event.data());

            return SseEmitter.event()
                    .name(event.type().name())
                    .id(event.id())
                    .data(jsonData)
                    .reconnectTime(3000L); // 3 second reconnect time

        } catch (JsonProcessingException e) {
            log.error("Failed to serialize event data for event type: {}", event.type(), e);
            throw new RuntimeException("Failed to build SSE event", e);
        }
    }

    /**
     * Builds an SSE event with a custom event type and data.
     */
    public SseEmitter.SseEventBuilder build(EventType eventType, Object data) {
        SseEvent sseEvent = new SseEvent(eventType, data);
        return build(sseEvent);
    }


    /**
     * Builds a comment-only SSE event (useful for keepalive).
     */
    public SseEmitter.SseEventBuilder buildComment(String comment) {
        return SseEmitter.event()
                .comment(comment);
    }

    /**
     * Builds a heartbeat event.
     */
    public SseEmitter.SseEventBuilder buildHeartbeat() {
        return SseEmitter.event()
                .name(EventType.HEARTBEAT.name())
                .data("") // Empty data for heartbeat
                .reconnectTime(3000L);
    }

    /**
     * Creates a simple data-only event (no event type).
     */
    public SseEmitter.SseEventBuilder buildDataOnly(Object data) {
        try {
            String jsonData = objectMapper.writeValueAsString(data);
            return SseEmitter.event()
                    .data(jsonData);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize data-only event", e);
            throw new RuntimeException("Failed to build data-only SSE event", e);
        }
    }
}
