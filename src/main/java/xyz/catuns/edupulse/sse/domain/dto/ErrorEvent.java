package xyz.catuns.edupulse.sse.domain.dto;

import xyz.catuns.edupulse.sse.exception.SseErrorCode;

public record ErrorEvent(SseErrorCode code, String errorMessage) {
}
