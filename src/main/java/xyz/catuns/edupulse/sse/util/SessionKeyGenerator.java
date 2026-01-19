package xyz.catuns.edupulse.sse.util;

import xyz.catuns.edupulse.sse.domain.model.SessionKey;

import java.util.UUID;
import java.util.regex.Pattern;

public class SessionKeyGenerator {
    // Pattern for validating student and session IDs (alphanumeric, dash, underscore)
    private static final Pattern ID_PATTERN = Pattern.compile("^[a-zA-Z0-9_-]+$");

    // Minimum and maximum lengths for IDs
    private static final int MIN_ID_LENGTH = 3;
    private static final int MAX_ID_LENGTH = 100;

    private SessionKeyGenerator() {
        // Utility class - prevent instantiation
    }

    /**
     * Creates a SessionKey from studentId and sessionId.
     * Validates format and throws IllegalArgumentException if invalid.
     */
    public static SessionKey createKey(UUID studentId, UUID sessionId) {
        validateId(studentId.toString(), "studentId");
        validateId(sessionId.toString(), "sessionId");
        return new SessionKey(studentId, sessionId);
    }

    /**
     * Parses a composite cache key back into a SessionKey.
     * Expected format: "studentId:sessionId"
     */
    public static SessionKey parseKey(String compositeKey) {
        if (compositeKey == null || compositeKey.isBlank()) {
            throw new IllegalArgumentException("Composite key cannot be null or blank");
        }

        String[] parts = compositeKey.split(":", 2);
        if (parts.length != 2) {
            throw new IllegalArgumentException(
                    "Invalid composite key format. Expected 'studentId:sessionId', got: " + compositeKey
            );
        }

        return createKey(UUID.fromString(parts[0]), UUID.fromString(parts[1]));
    }

    /**
     * Validates that an ID meets format requirements.
     */
    public static boolean validate(String id) {
        if (id == null || id.isBlank()) {
            return false;
        }

        String trimmed = id.trim();

        if (trimmed.length() < MIN_ID_LENGTH || trimmed.length() > MAX_ID_LENGTH) {
            return false;
        }

        return ID_PATTERN.matcher(trimmed).matches();
    }

    /**
     * Validates a SessionKey's format.
     */
    public static boolean validate(SessionKey sessionKey) {
        if (sessionKey == null) {
            return false;
        }
        return validate(sessionKey.studentId().toString()) && validate(sessionKey.sessionId().toString());
    }

    /**
     * Validates an ID and throws IllegalArgumentException if invalid.
     */
    private static void validateId(String id, String fieldName) {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException(fieldName + " cannot be null or blank");
        }

        String trimmed = id.trim();

        if (trimmed.length() < MIN_ID_LENGTH) {
            throw new IllegalArgumentException(
                    fieldName + " must be at least " + MIN_ID_LENGTH + " characters"
            );
        }

        if (trimmed.length() > MAX_ID_LENGTH) {
            throw new IllegalArgumentException(
                    fieldName + " must not exceed " + MAX_ID_LENGTH + " characters"
            );
        }

        if (!ID_PATTERN.matcher(trimmed).matches()) {
            throw new IllegalArgumentException(
                    fieldName + " must contain only alphanumeric characters, dashes, and underscores"
            );
        }
    }
}
