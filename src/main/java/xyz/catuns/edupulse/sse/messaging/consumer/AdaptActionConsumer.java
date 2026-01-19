package xyz.catuns.edupulse.sse.messaging.consumer;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import xyz.catuns.edupulse.common.messaging.events.adapt.AdaptAction;
import xyz.catuns.edupulse.sse.service.EventRoutingService;

/**
 * Kafka consumer for AdaptAction events.
 * Listens to the adapt-actions topic and routes events to SSE connections.
 */
@Component
public class AdaptActionConsumer {

    private static final Logger log = LoggerFactory.getLogger(AdaptActionConsumer.class);

    private final EventRoutingService routingService;
    private final Timer kafkaProcessingTimer;
    private final Counter kafkaDeserializationErrorCounter;

    public AdaptActionConsumer(
            EventRoutingService routingService,
            Timer kafkaProcessingTimer,
            Counter kafkaDeserializationErrorCounter) {
        this.routingService = routingService;
        this.kafkaProcessingTimer = kafkaProcessingTimer;
        this.kafkaDeserializationErrorCounter = kafkaDeserializationErrorCounter;
    }

    /**
     * Consumes AdaptAction events from Kafka.
     * Uses manual acknowledgment for reliable message processing.
     */
    @KafkaListener(
            topics = "${app.kafka.topics.adapt}",
            containerFactory = "kafkaListenerContainerFactory",
//            containerFactory = "adaptActionListenerContainerFactory",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumeAdaptAction(
            ConsumerRecord<String, AdaptAction> record,
            Acknowledgment acknowledgment) {

        kafkaProcessingTimer.record(() -> {
            try {
                AdaptAction adaptAction = record.value();

                if (adaptAction == null) {
                    log.warn("Received null AdaptAction from partition {} offset {}",
                            record.partition(),
                            record.offset());
                    acknowledgment.acknowledge();
                    return;
                }

                log.debug("Consumed AdaptAction event: eventId={}, studentId={}, sessionId={}, actionType={}",
                        adaptAction.getEnvelope().getId(),
                        adaptAction.getEnvelope().getStudentId(),
                        adaptAction.getEnvelope().getSessionId(),
                        adaptAction.getActionType());

                // Route to appropriate SSE connections
                routingService.routeAdaptActionEvent(adaptAction);

                // Manually acknowledge after successful processing
                acknowledgment.acknowledge();

                log.trace("Successfully processed and acknowledged AdaptAction event {}",
                        adaptAction.getEnvelope().getId());

            } catch (Exception e) {
                log.error("Error processing AdaptAction from partition {} offset {}",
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
        log.error("Consumer error for AdaptAction at partition {} offset {}: {}",
                record.partition(),
                record.offset(),
                exception.getMessage(),
                exception);

        kafkaDeserializationErrorCounter.increment();
    }
}