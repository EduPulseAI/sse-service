package xyz.catuns.edupulse.sse.domain.model;

public record SseStatsResponse(Object totalConnectionCount, Object activeSessionCount, Object activeSseConnections,
                               Object statistics) {
}
