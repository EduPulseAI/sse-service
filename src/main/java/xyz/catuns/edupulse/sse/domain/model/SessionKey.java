package xyz.catuns.edupulse.sse.domain.model;

public record SessionKey(String studentId, String sessionId) {

    public String toCacheKey() {
        return studentId + ":" + sessionId;
    }
}
