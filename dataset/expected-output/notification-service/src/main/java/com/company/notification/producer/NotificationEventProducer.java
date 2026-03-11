package com.company.notification.producer;

import com.company.notification.config.MyKafkaConfig;
import com.company.notification.model.NotificationRequest;
import com.internal.mykafka.MessageHeaders;
import com.internal.mykafka.PublishResult;
import com.internal.mykafka.spring.MyKafkaTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes {@link NotificationRequest} messages to the
 * "notification.notification.outbound" MyKafka stream.
 *
 * Migrated from Kafka: NotificationEventProducer.java
 *
 * Key migration changes:
 * - KafkaTemplate<String, NotificationRequest> → MyKafkaTemplate<String, NotificationRequest>
 * - ProducerRecord with Kafka Headers (byte[]) → MyKafkaTemplate.send() with MessageHeaders (String)
 * - Kafka Headers: new RecordHeader("key", value.getBytes(UTF_8)) →
 *   MessageHeaders.builder().add("key", stringValue).build()
 * - SendResult → PublishResult
 * - result.getRecordMetadata().topic() → result.getStreamName()
 * - result.getRecordMetadata().offset() → result.getPosition()
 * - result.getRecordMetadata().partition() → result.getPartition()
 * - sendToPartition() → Discouraged in MyKafka; use key-based routing instead (see below)
 * - Stream naming: "notification-outbound-events" → "notification.notification.outbound"
 *   (follows {domain}.{entity}.{event-type} convention per CS-MSG-003, Section 3)
 * - Required mk-* headers added on all outbound messages (CS-MSG-003, Section 4)
 */
@Component
public class NotificationEventProducer {

    private static final Logger log = LoggerFactory.getLogger(NotificationEventProducer.class);

    private static final String ORIGIN_SERVICE = "notification-service";

    // Migrated from Kafka: KafkaTemplate → MyKafkaTemplate
    private final MyKafkaTemplate<String, NotificationRequest> myKafkaTemplate;

    public NotificationEventProducer(MyKafkaTemplate<String, NotificationRequest> myKafkaTemplate) {
        this.myKafkaTemplate = myKafkaTemplate;
    }

    /**
     * Publish a notification event to the outbound stream.
     *
     * Migrated from Kafka: the original used ProducerRecord with byte[] headers.
     * MyKafka uses MyKafkaTemplate.send() with MessageHeaders (String values).
     *
     * @param notification the notification to publish
     * @param correlationId the correlation ID for tracing across services
     * @return a CompletableFuture that completes when the broker acknowledges the message
     */
    public CompletableFuture<PublishResult> send(NotificationRequest notification, String correlationId) {
        log.info("Publishing notification event: type={}, recipientId={}, notificationId={}, correlationId={}",
                notification.getType(), notification.getRecipientId(),
                notification.getNotificationId(), correlationId);

        // Migrated from Kafka: Kafka headers were byte[] values added via RecordHeader:
        //   record.headers().add(new RecordHeader("correlation-id", id.getBytes(UTF_8)));
        //   record.headers().add(new RecordHeader("source-service", "notification-service".getBytes(UTF_8)));
        // MyKafka uses MessageHeaders with String values and a builder pattern.
        // Required headers per CS-MSG-003, Section 4: mk-correlation-id, mk-origin-service, mk-timestamp
        MessageHeaders headers = MessageHeaders.builder()
                .correlationId(correlationId != null ? correlationId : UUID.randomUUID().toString())
                .originService(ORIGIN_SERVICE)
                .add(MessageHeaders.HEADER_TIMESTAMP, Instant.now().toString())
                .add(MessageHeaders.HEADER_CONTENT_TYPE, "application/json")
                .add("mk-notification-type", notification.getType().name())
                .build();

        // Migrated from Kafka: kafkaTemplate.send(new ProducerRecord<>(TOPIC, key, value))
        // MyKafka uses a simpler API: myKafkaTemplate.send(streamName, key, value, headers)
        // The notification ID is used as the key for partition routing (ordering per notification)
        CompletableFuture<PublishResult> future = myKafkaTemplate.send(
                MyKafkaConfig.STREAM_NOTIFICATION_OUTBOUND,
                notification.getNotificationId(),
                notification,
                headers
        );

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish notification event: notificationId={}, correlationId={}, error={}",
                        notification.getNotificationId(), correlationId, ex.getMessage(), ex);
            } else {
                // Migrated from Kafka:
                //   result.getRecordMetadata().topic() → result.getStreamName()
                //   result.getRecordMetadata().partition() → result.getPartition()
                //   result.getRecordMetadata().offset() → result.getPosition()
                log.info("Notification event published successfully: notificationId={}, stream={}, partition={}, position={}, messageId={}",
                        notification.getNotificationId(),
                        result.getStreamName(),
                        result.getPartition(),
                        result.getPosition(),
                        result.getMessageId());
            }
        });

        return future;
    }

    /**
     * Publish a notification event and block until the broker confirms receipt.
     * Used in flows where we need confirmation before proceeding.
     *
     * @param notification the notification to publish
     * @param correlationId the correlation ID for tracing
     * @return the publish result containing stream/partition/position metadata
     */
    public PublishResult sendSync(NotificationRequest notification, String correlationId) {
        try {
            return send(notification, correlationId).get();
        } catch (Exception e) {
            log.error("Synchronous send failed for notificationId={}: {}",
                    notification.getNotificationId(), e.getMessage(), e);
            throw new RuntimeException("Failed to publish notification event synchronously", e);
        }
    }

    /**
     * Migrated from Kafka: sendToPartition() method.
     *
     * NOTE: Direct partition send is DISCOURAGED in MyKafka. The MyKafkaPublisher.sendToPartition()
     * method exists but is marked as discouraged in the SDK. Instead, use key-based routing:
     * messages with the same key are guaranteed to go to the same partition.
     *
     * The notification ID is already used as the message key (see send() above),
     * which ensures all events for the same notification land on the same partition,
     * preserving ordering guarantees per notification.
     *
     * If you need deterministic partition assignment, use a consistent key strategy
     * (e.g., recipientId for per-user ordering) rather than direct partition targeting.
     */
    public CompletableFuture<PublishResult> sendWithKeyRouting(NotificationRequest notification,
                                                               String routingKey,
                                                               String correlationId) {
        log.info("Publishing notification with key-based routing: routingKey={}, notificationId={}",
                routingKey, notification.getNotificationId());

        MessageHeaders headers = MessageHeaders.builder()
                .correlationId(correlationId != null ? correlationId : UUID.randomUUID().toString())
                .originService(ORIGIN_SERVICE)
                .add(MessageHeaders.HEADER_TIMESTAMP, Instant.now().toString())
                .add(MessageHeaders.HEADER_CONTENT_TYPE, "application/json")
                .add("mk-notification-type", notification.getType().name())
                .build();

        // Use routingKey (e.g., recipientId) as the message key for partition routing
        // instead of direct partition assignment
        return myKafkaTemplate.send(
                MyKafkaConfig.STREAM_NOTIFICATION_OUTBOUND,
                routingKey,
                notification,
                headers
        );
    }
}
