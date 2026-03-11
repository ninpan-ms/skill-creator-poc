package com.company.notification.handler;

import com.company.notification.config.MyKafkaConfig;
import com.internal.mykafka.MessageHeaders;
import com.internal.mykafka.PublishResult;
import com.internal.mykafka.StreamMessage;
import com.internal.mykafka.spring.MyKafkaTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Centralized error handler for MyKafka consumers in the notification service.
 * Routes unprocessable messages to the dead letter stream with error metadata.
 *
 * Migrated from Kafka: KafkaErrorHandler.java
 *
 * Key migration changes:
 * - Replaced CommonErrorHandler + DeadLetterPublishingRecoverer pattern with
 *   MyKafka's error handler pattern.
 * - Kafka's DeadLetterPublishingRecoverer automatically published failed records
 *   to a DLT (dead letter topic). MyKafka does not have an exact equivalent
 *   auto-DLT mechanism in the Spring integration layer, so we implement manual
 *   dead letter publishing using MyKafkaTemplate.
 * - Dead letter stream follows naming convention: "notification.notification.dead-letter"
 *   (CS-MSG-003, Section 7: {original-stream-name}.dls pattern, adapted to our domain)
 * - Error metadata is included as MessageHeaders (String values, not byte[] like Kafka)
 * - Headers follow the mk-dls-* prefix convention for dead letter metadata
 *   (see MyKafka error-handling.md: DLS Message Format)
 */
@Component("myKafkaErrorHandler")
public class MyKafkaErrorHandler {

    private static final Logger log = LoggerFactory.getLogger(MyKafkaErrorHandler.class);

    private final MyKafkaTemplate<String, Object> deadLetterTemplate;

    public MyKafkaErrorHandler(MyKafkaTemplate<String, Object> deadLetterTemplate) {
        this.deadLetterTemplate = deadLetterTemplate;
    }

    /**
     * Handle a failed message by publishing it to the dead letter stream
     * with error metadata headers.
     *
     * Migrated from Kafka: the original used DeadLetterPublishingRecoverer which
     * automatically published to a DLT and added exception headers as byte[].
     * MyKafka uses explicit publishing with MessageHeaders (String values).
     *
     * @param message the failed message
     * @param exception the exception that caused the failure
     */
    public void handleError(StreamMessage<?, ?> message, Exception exception) {
        log.error("Handling failed message: stream={}, partition={}, position={}, key={}, error={}",
                message.streamName(), message.partition(), message.position(),
                message.key(), exception.getMessage(), exception);

        try {
            // Preserve original headers and add error metadata
            // Migrated from Kafka: Kafka DLT headers were byte[] (e.g., kafka_dlt-exception-message).
            // MyKafka uses String-valued headers with mk-dls-* prefix convention.
            MessageHeaders.Builder headersBuilder = MessageHeaders.builder()
                    // Required headers (CS-MSG-003, Section 4)
                    .correlationId(getOriginalCorrelationId(message))
                    .originService("notification-service")
                    .add(MessageHeaders.HEADER_TIMESTAMP, Instant.now().toString())
                    // Dead letter metadata headers (MyKafka error-handling.md: DLS Message Format)
                    .add("mk-dls-original-stream", message.streamName())
                    .add("mk-dls-original-partition", String.valueOf(message.partition()))
                    .add("mk-dls-original-position", String.valueOf(message.position()))
                    .add("mk-dls-error-message", truncate(exception.getMessage(), 500))
                    .add("mk-dls-error-class", exception.getClass().getName())
                    .add("mk-dls-timestamp", Instant.now().toString());

            // Preserve the original mk-retry-count if present
            String retryCount = message.headers() != null
                    ? message.headers().get("mk-retry-count")
                    : null;
            if (retryCount != null) {
                headersBuilder.add("mk-dls-retry-count", retryCount);
            }

            MessageHeaders headers = headersBuilder.build();

            String key = message.key() != null ? message.key().toString() : "unknown";

            // Publish to the dead letter stream
            deadLetterTemplate.send(
                    MyKafkaConfig.STREAM_NOTIFICATION_DEAD_LETTER,
                    key,
                    message.value(),
                    headers
            ).whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("CRITICAL: Failed to publish to dead letter stream! " +
                                    "Original message at stream={}, partition={}, position={} may be lost. Error: {}",
                            message.streamName(), message.partition(), message.position(),
                            ex.getMessage(), ex);
                } else {
                    log.warn("Message routed to dead letter stream: originalStream={}, " +
                                    "originalPosition={}, dlsStream={}, dlsPosition={}",
                            message.streamName(), message.position(),
                            result.getStreamName(), result.getPosition());
                }
            });

        } catch (Exception e) {
            log.error("CRITICAL: Error handler itself failed! Original message at " +
                            "stream={}, partition={}, position={} may be lost. Handler error: {}",
                    message.streamName(), message.partition(), message.position(),
                    e.getMessage(), e);
        }
    }

    /**
     * Extract the original correlation ID from the message headers.
     * Falls back to generating a new UUID if not present.
     */
    private String getOriginalCorrelationId(StreamMessage<?, ?> message) {
        if (message.headers() != null) {
            String correlationId = message.headers().get(MessageHeaders.HEADER_CORRELATION_ID);
            if (correlationId != null) {
                return correlationId;
            }
        }
        return UUID.randomUUID().toString();
    }

    /**
     * Truncate a string to avoid oversized headers.
     */
    private String truncate(String value, int maxLength) {
        if (value == null) {
            return "null";
        }
        return value.length() > maxLength ? value.substring(0, maxLength) + "..." : value;
    }
}
