package xyz.catuns.edupulse.sse.domain.model;

public record SseHealthResponse(String up, Object totalConnectionCount, Object activeSessionCount,
                                int maxConnectionsPerSession) {
}
