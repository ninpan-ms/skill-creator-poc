package com.company.notification.consumer;

import com.company.notification.config.MyKafkaConfig;
import com.company.notification.model.UserRegisteredEvent;
import com.company.notification.service.NotificationService;
import com.internal.mykafka.StreamMessage;
import com.internal.mykafka.spring.MyKafkaAcknowledgment;
import com.internal.mykafka.spring.MyKafkaListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Consumes user registration events from the "users.user.registered" MyKafka stream.
 *
 * When a new user registers, this consumer triggers a welcome email notification.
 *
 * Migrated from Kafka: UserEventConsumer.java
 *
 * Key migration changes:
 * - @KafkaListener → @MyKafkaListener (streams instead of topics, readerGroup instead of groupId)
 * - ConsumerRecord<String, UserRegisteredEvent> → StreamMessage<String, UserRegisteredEvent>
 * - Acknowledgment → MyKafkaAcknowledgment (adds negativeAcknowledge() support)
 * - Header access: Kafka used @Header with byte[] values requiring charset conversion.
 *   MyKafka uses StreamMessage.headers().get() which returns String values directly.
 * - record.offset() → message.position()
 * - record.topic() → message.streamName()
 * - Reader group naming follows {service-name}-{function}-group convention (CS-MSG-003, Section 6)
 */
@Component
public class UserEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(UserEventConsumer.class);

    private final NotificationService notificationService;

    public UserEventConsumer(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    /**
     * MyKafka listener for user registration events.
     *
     * Migrated from Kafka: @KafkaListener(topics = "user-registered-events",
     *     groupId = "notification-service-user-group")
     *
     * Uses manual position commit via MyKafkaAcknowledgment to ensure at-least-once
     * delivery semantics. Position is committed only after successful processing.
     */
    @MyKafkaListener(
            streams = MyKafkaConfig.STREAM_USER_REGISTERED,
            readerGroup = "notification-service-user-group",
            concurrency = 1,
            errorHandler = "myKafkaErrorHandler"
    )
    public void onUserRegistered(StreamMessage<String, UserRegisteredEvent> message,
                                  MyKafkaAcknowledgment acknowledgment) {

        UserRegisteredEvent event = message.value();

        // Migrated from Kafka: header access was @Header(KafkaHeaders.RECEIVED_TOPIC) String topic
        // and @Header("correlation-id") byte[] correlationIdBytes with charset conversion.
        // MyKafka headers are String values accessed directly via message.headers().get().
        String correlationId = message.headers().get("mk-correlation-id");
        String originService = message.headers().get("mk-origin-service");

        // Migrated from Kafka: record.offset() → message.position(), record.topic() → message.streamName()
        log.info("Received user registered event: userId={}, email={}, stream={}, partition={}, position={}, correlationId={}, origin={}",
                event.getUserId(), event.getEmail(),
                message.streamName(), message.partition(), message.position(),
                correlationId, originService);

        try {
            notificationService.sendWelcomeNotification(event, correlationId);

            // Migrated from Kafka: acknowledgment.acknowledge() is the same API,
            // but MyKafka commits "position" (not "offset")
            acknowledgment.acknowledge();
            log.debug("Position committed: stream={}, partition={}, position={}",
                    message.streamName(), message.partition(), message.position());

        } catch (Exception e) {
            log.error("Failed to process user registered event: userId={}, position={}, error={}",
                    event.getUserId(), message.position(), e.getMessage(), e);
            // Migrated from Kafka: Kafka had no negativeAcknowledge(). Errors were handled
            // by throwing an exception and relying on the DefaultErrorHandler retry.
            // MyKafka supports negativeAcknowledge(Duration) which re-delivers after a delay.
            acknowledgment.negativeAcknowledge(java.time.Duration.ofSeconds(10));
        }
    }
}
