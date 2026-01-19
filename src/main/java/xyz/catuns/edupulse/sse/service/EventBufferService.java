package xyz.catuns.edupulse.sse.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import xyz.catuns.edupulse.sse.config.properties.SseProperties;
import xyz.catuns.edupulse.sse.domain.model.SessionKey;
import xyz.catuns.edupulse.sse.domain.model.SseEvent;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Service for buffering events to support client reconnection.
 * Maintains a circular buffer of recent events per session.
 */
@Service
@Slf4j
public class EventBufferService {


    private final SseProperties sseProperties;

    // Map of SessionKey to circular buffer of events
    private final Map<SessionKey, CircularEventBuffer> buffers = new ConcurrentHashMap<>();

    public EventBufferService(SseProperties sseProperties) {
        this.sseProperties = sseProperties;
    }

    /**
     * Buffers an event for a session if buffering is enabled.
     */
    public void bufferEvent(SessionKey sessionKey, SseEvent event) {
        if (!sseProperties.isEnableBuffering()) {
            return;
        }

        buffers.computeIfAbsent(sessionKey, key ->
                new CircularEventBuffer(sseProperties.getBufferSize())
        ).addEvent(event);

        log.trace("Buffered event {} for session {}",
                event.getEventId(),
                sessionKey.toCacheKey());
    }

    /**
     * Gets buffered events since a specific event ID.
     * Returns events newer than the specified lastEventId.
     */
    public List<SseEvent> getBufferedEvents(SessionKey sessionKey, String lastEventId) {
        if (!sseProperties.isEnableBuffering()) {
            return Collections.emptyList();
        }

        CircularEventBuffer buffer = buffers.get(sessionKey);
        if (buffer == null) {
            log.debug("No buffer found for session {}", sessionKey.toCacheKey());
            return Collections.emptyList();
        }

        List<SseEvent> events = buffer.getEventsSince(lastEventId);

        log.debug("Retrieved {} buffered events for session {} since event {}",
                events.size(),
                sessionKey.toCacheKey(),
                lastEventId);

        return events;
    }

    /**
     * Gets all buffered events for a session.
     */
    public List<SseEvent> getAllBufferedEvents(SessionKey sessionKey) {
        if (!sseProperties.isEnableBuffering()) {
            return Collections.emptyList();
        }

        CircularEventBuffer buffer = buffers.get(sessionKey);
        return buffer != null ? buffer.getAllEvents() : Collections.emptyList();
    }

    /**
     * Clears the buffer for a specific session.
     */
    public void clearBuffer(SessionKey sessionKey) {
        CircularEventBuffer removed = buffers.remove(sessionKey);
        if (removed != null) {
            log.debug("Cleared event buffer for session {} ({} events)",
                    sessionKey.toCacheKey(),
                    removed.size());
        }
    }

    /**
     * Gets the number of buffered events for a session.
     */
    public int getBufferSize(SessionKey sessionKey) {
        CircularEventBuffer buffer = buffers.get(sessionKey);
        return buffer != null ? buffer.size() : 0;
    }

    /**
     * Clears all buffers (for shutdown or testing).
     */
    public void clearAll() {
        int sessionCount = buffers.size();
        buffers.clear();
        log.info("Cleared all event buffers ({} sessions)", sessionCount);
    }

    /**
     * Gets buffer statistics.
     */
    public Map<String, Object> getStatistics() {
        int totalBufferedEvents = buffers.values().stream()
                .mapToInt(CircularEventBuffer::size)
                .sum();

        return Map.of(
                "bufferedSessions", buffers.size(),
                "totalBufferedEvents", totalBufferedEvents,
                "bufferCapacityPerSession", sseProperties.getBufferSize(),
                "bufferingEnabled", sseProperties.isEnableBuffering()
        );
    }

    /**
     * Circular buffer implementation for events.
     * Thread-safe, fixed-size FIFO buffer.
     */
    private static class CircularEventBuffer {

        private final int capacity;
        private final LinkedList<SseEvent> events;

        public CircularEventBuffer(int capacity) {
            this.capacity = capacity;
            this.events = new LinkedList<>();
        }

        public synchronized void addEvent(SseEvent event) {
            // Add to end
            events.addLast(event);

            // Remove oldest if over capacity
            if (events.size() > capacity) {
                events.removeFirst();
            }
        }

        public synchronized List<SseEvent> getEventsSince(String lastEventId) {
            if (lastEventId == null || lastEventId.isBlank()) {
                return new ArrayList<>(events);
            }

            // Find the index of lastEventId
            int startIndex = -1;
            for (int i = 0; i < events.size(); i++) {
                if (events.get(i).getEventId().equals(lastEventId)) {
                    startIndex = i;
                    break;
                }
            }

            // If lastEventId not found, return all events
            if (startIndex == -1) {
                return new ArrayList<>(events);
            }

            // Return events after lastEventId
            return events.stream()
                    .skip(startIndex + 1)
                    .collect(Collectors.toList());
        }

        public synchronized List<SseEvent> getAllEvents() {
            return new ArrayList<>(events);
        }

        public synchronized int size() {
            return events.size();
        }

        public synchronized void clear() {
            events.clear();
        }
    }
}