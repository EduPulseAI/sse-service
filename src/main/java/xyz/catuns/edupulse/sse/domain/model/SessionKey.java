package xyz.catuns.edupulse.sse.domain.model;

import java.util.UUID;

public record SessionKey(UUID studentId, UUID sessionId) {

    public String toCacheKey() {
        return studentId.toString() + ":" + sessionId.toString();
    }
}
