package xyz.catuns.edupulse.sse.config.properties;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Positive;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Data
@ConfigurationProperties(prefix = "app.sse")
@Validated
public class SseProperties {
    /**
     * Heartbeat interval in milliseconds to keep connections alive.
     * Default: 30 seconds
     */
    @Positive
    private long heartbeatInterval = 30000;

    /**
     * Maximum concurrent SSE connections allowed per session.
     * Default: 5 connections
     */
    @Min(1)
    @Max(10)
    private int maxConnectionsPerSession = 5;

    /**
     * Timeout for inactive SSE connections in milliseconds.
     * Default: 10 minutes (600000 ms)
     */
    @Positive
    private long connectionTimeout = 600000;

    /**
     * Enable buffering of events for reconnection scenarios.
     * When enabled, missed events are stored in memory for client reconnection.
     * Default: true
     */
    private boolean enableBuffering = true;

    /**
     * Size of event buffer for missed events during reconnection.
     * Only used when enableBuffering is true.
     * Default: 50 events
     */
    @Min(10)
    @Max(500)
    private int bufferSize = 50;

    /**
     * Enable compression for SSE responses.
     * Default: true
     */
    private boolean enableCompression = true;

    /**
     * Custom comment to send with SSE events for debugging.
     * Set to null or empty to disable.
     */
    private String customComment;
}
