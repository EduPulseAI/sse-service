package xyz.catuns.edupulse.sse.messaging.consumer;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import xyz.catuns.edupulse.common.messaging.events.engagement.EngagementScore;
import xyz.catuns.edupulse.sse.service.EventRoutingService;

/**
 * Kafka consumer for EngagementScore events.
 * Listens to the engagement topic and routes events to SSE connections.
 */
@Component
public class EngagementScoreConsumer {

    private static final Logger log = LoggerFactory.getLogger(EngagementScoreConsumer.class);

    private final EventRoutingService routingService;
    private final Timer kafkaProcessingTimer;
    private final Counter kafkaDeserializationErrorCounter;

    public EngagementScoreConsumer(
            EventRoutingService routingService,
            Timer kafkaProcessingTimer,
            Counter kafkaDeserializationErrorCounter) {
        this.routingService = routingService;
        this.kafkaProcessingTimer = kafkaProcessingTimer;
        this.kafkaDeserializationErrorCounter = kafkaDeserializationErrorCounter;
    }

    /**
     * Consumes EngagementScore events from Kafka.
     * Uses manual acknowledgment for reliable message processing.
     */
    @KafkaListener(
            topics = "${app.kafka.topics.engagement}",
            containerFactory = "kafkaListenerContainerFactory",
//            containerFactory = "engagementListenerContainerFactory",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumeEngagementScore(
            ConsumerRecord<String, EngagementScore> record,
            Acknowledgment acknowledgment
    ) {
        kafkaProcessingTimer.record(() -> {
            try {
                EngagementScore engagementScore = record.value();

                if (engagementScore == null) {
                    log.warn("Received null EngagementScore from partition {} offset {}",
                            record.partition(),
                            record.offset());
                    acknowledgment.acknowledge();
                    return;
                }

                log.debug("Consumed EngagementScore event: eventId={}, studentId={}, sessionId={}, score={}",
                        engagementScore.getEnvelope().getId(),
                        engagementScore.getEnvelope().getStudentId(),
                        engagementScore.getEnvelope().getSessionId(),
                        engagementScore.getScore());

                // Route to appropriate SSE connections
                routingService.routeEngagementEvent(engagementScore);

                // Manually acknowledge after successful processing
                acknowledgment.acknowledge();

                log.trace("Successfully processed and acknowledged EngagementScore event {}",
                        engagementScore.getEnvelope().getId());

            } catch (Exception e) {
                log.error("Error processing EngagementScore from partition {} offset {}",
                        record.partition(),
                        record.offset(),
                        e);

                kafkaDeserializationErrorCounter.increment();

                // Acknowledge anyway to avoid blocking the consumer
                // Consider implementing a dead-letter queue for production
                acknowledgment.acknowledge();
            }
        });
    }

    /**
     * Handles consumer errors (invoked by Kafka listener error handler).
     */
    public void handleConsumerError(Exception exception, ConsumerRecord<?, ?> record) {
        log.error("Consumer error for EngagementScore at partition {} offset {}: {}",
                record.partition(),
                record.offset(),
                exception.getMessage(),
                exception);

        kafkaDeserializationErrorCounter.increment();
    }
}