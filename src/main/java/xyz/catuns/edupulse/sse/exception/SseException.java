package xyz.catuns.edupulse.sse.exception;

import lombok.Getter;

import static xyz.catuns.edupulse.sse.exception.SseErrorCode.SSE_ERROR;

@Getter
public class SseException extends RuntimeException {

    protected final SseErrorCode code;

    public SseException(String message) {
        this(message, SSE_ERROR);
    }

    public SseException(String message, SseErrorCode code) {
        this(message, code, (Throwable) null);
    }

    public SseException(String message, SseErrorCode code, Throwable cause) {
        super(message, cause);
        this.code = code;
    }
}
