package xyz.catuns.edupulse.sse.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Configuration for application metrics and monitoring.
 * Provides metrics for SSE connections, Kafka events, and system health.
 */
@Configuration
public class MetricsConfig {

    private final MeterRegistry meterRegistry;

    // Atomic counters for real-time metrics
    private final AtomicInteger activeSseConnections = new AtomicInteger(0);
    private final AtomicInteger totalSseConnections = new AtomicInteger(0);

    public MetricsConfig(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        registerMetrics();
    }

    /**
     * Register custom metrics for the application.
     */
    private void registerMetrics() {
        // Gauge for active SSE connections
        Gauge.builder("edupulse.sse.connections.active", activeSseConnections, AtomicInteger::get)
                .description("Number of currently active SSE connections")
                .register(meterRegistry);

        // Gauge for total SSE connections since startup
        Gauge.builder("edupulse.sse.connections.total", totalSseConnections, AtomicInteger::get)
                .description("Total number of SSE connections since application startup")
                .register(meterRegistry);
    }

    /**
     * Counter for engagement events received from Kafka.
     */
    @Bean
    public Counter engagementEventCounter() {
        return Counter.builder("edupulse.kafka.events.engagement")
                .description("Total number of engagement events consumed from Kafka")
                .tag("event_type", "engagement")
                .register(meterRegistry);
    }

    /**
     * Counter for adapt action events received from Kafka.
     */
    @Bean
    public Counter adaptActionEventCounter() {
        return Counter.builder("edupulse.kafka.events.adapt_action")
                .description("Total number of adapt action events consumed from Kafka")
                .tag("event_type", "adapt_action")
                .register(meterRegistry);
    }

    /**
     * Timer for measuring SSE event delivery latency.
     */
    @Bean
    public Timer sseDeliveryTimer() {
        return Timer.builder("edupulse.sse.delivery.time")
                .description("Time taken to deliver events to SSE clients")
                .register(meterRegistry);
    }

    /**
     * Timer for Kafka event processing time.
     */
    @Bean
    public Timer kafkaProcessingTimer() {
        return Timer.builder("edupulse.kafka.processing.time")
                .description("Time taken to process Kafka events")
                .register(meterRegistry);
    }

    /**
     * Counter for SSE connection errors.
     */
    @Bean
    public Counter sseErrorCounter() {
        return Counter.builder("edupulse.sse.errors")
                .description("Total number of SSE connection errors")
                .register(meterRegistry);
    }

    /**
     * Counter for Kafka deserialization errors.
     */
    @Bean
    public Counter kafkaDeserializationErrorCounter() {
        return Counter.builder("edupulse.kafka.deserialization.errors")
                .description("Total number of Kafka deserialization errors")
                .register(meterRegistry);
    }

    // Methods to update atomic counters

    public void incrementActiveSseConnections() {
        activeSseConnections.incrementAndGet();
        totalSseConnections.incrementAndGet();
    }

    public void decrementActiveSseConnections() {
        activeSseConnections.decrementAndGet();
    }

    public int getActiveSseConnections() {
        return activeSseConnections.get();
    }
}