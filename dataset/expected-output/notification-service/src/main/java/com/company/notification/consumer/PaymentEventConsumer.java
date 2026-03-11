package com.company.notification.consumer;

import com.company.notification.config.MyKafkaConfig;
import com.company.notification.model.PaymentCompletedEvent;
import com.company.notification.service.NotificationService;
import com.internal.mykafka.StreamMessage;
import com.internal.mykafka.StreamPartition;
import com.internal.mykafka.ReassignmentCallback;
import com.internal.mykafka.spring.MyKafkaAcknowledgment;
import com.internal.mykafka.spring.MyKafkaListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collection;

/**
 * Consumes payment completed events from the "payments.payment.completed" MyKafka stream.
 *
 * Sends payment confirmation/receipt notifications to customers after successful payments.
 *
 * Migrated from Kafka: PaymentEventConsumer.java
 *
 * Key migration changes:
 * - @KafkaListener → @MyKafkaListener (streams instead of topics, readerGroup instead of groupId)
 * - @RetryableTopic → NOT supported in MyKafka. Replaced with try/catch and
 *   MyKafkaAcknowledgment.negativeAcknowledge(Duration) for retry with delay.
 *   This is a MyKafka-native alternative that re-delivers the message after the specified
 *   delay without requiring separate retry topics. See SDK: MyKafkaAcknowledgment.java
 * - ConsumerRebalanceListener → ReassignmentCallback (onPartitionsAssigned/onPartitionsRevoked)
 * - TopicPartition → StreamPartition (uses streamName() instead of topic())
 * - offset → position (terminology change throughout)
 * - Reader group naming follows {service-name}-{function}-group convention (CS-MSG-003, Section 6)
 */
@Component
public class PaymentEventConsumer implements ReassignmentCallback {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventConsumer.class);

    /**
     * Migrated from Kafka: was configured via @RetryableTopic(attempts = "4", backoff = @Backoff(...)).
     * MyKafka does not support @RetryableTopic. Instead, we use negativeAcknowledge(Duration)
     * for built-in retry with delay, and route to DLS after max attempts.
     */
    private static final int MAX_RETRY_ATTEMPTS = 3;
    private static final long RETRY_DELAY_SECONDS = 10;

    private final NotificationService notificationService;

    public PaymentEventConsumer(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    /**
     * MyKafka listener for payment completed events.
     *
     * Migrated from Kafka:
     *   @KafkaListener(topics = "payment-completed-events",
     *       groupId = "notification-service-payment-group")
     *   @RetryableTopic(attempts = "4",
     *       backoff = @Backoff(delay = 1000, multiplier = 2.0, maxDelay = 10000))
     *
     * MyKafka does NOT support @RetryableTopic (no automatic retry topic creation).
     * Instead, retry logic is implemented via try/catch with negativeAcknowledge(Duration),
     * which tells the MyKafka reader to re-deliver the message after the specified delay.
     * After MAX_RETRY_ATTEMPTS, the message is routed to the dead letter stream
     * by the error handler.
     */
    @MyKafkaListener(
            streams = MyKafkaConfig.STREAM_PAYMENT_COMPLETED,
            readerGroup = "notification-service-payment-group",
            concurrency = 2,
            errorHandler = "myKafkaErrorHandler"
    )
    public void onPaymentCompleted(StreamMessage<String, PaymentCompletedEvent> message,
                                   MyKafkaAcknowledgment acknowledgment) {

        PaymentCompletedEvent event = message.value();

        // Migrated from Kafka: header values are String (not byte[]), no charset conversion needed
        String correlationId = message.headers().get("mk-correlation-id");
        String retryCountStr = message.headers().get("mk-retry-count");
        int retryCount = retryCountStr != null ? Integer.parseInt(retryCountStr) : 0;

        // Migrated from Kafka: record.offset() → message.position(), record.topic() → message.streamName()
        log.info("Received payment completed event: paymentId={}, orderId={}, amount={} {}, " +
                        "stream={}, partition={}, position={}, correlationId={}, retryCount={}",
                event.getPaymentId(), event.getOrderId(), event.getAmount(), event.getCurrency(),
                message.streamName(), message.partition(), message.position(),
                correlationId, retryCount);

        try {
            notificationService.sendPaymentConfirmationNotification(event, correlationId);

            // Commit position on success
            acknowledgment.acknowledge();
            log.debug("Position committed: stream={}, partition={}, position={}",
                    message.streamName(), message.partition(), message.position());

        } catch (Exception e) {
            log.error("Failed to process payment event (attempt {}/{}): paymentId={}, orderId={}, error={}",
                    retryCount + 1, MAX_RETRY_ATTEMPTS,
                    event.getPaymentId(), event.getOrderId(), e.getMessage(), e);

            if (retryCount < MAX_RETRY_ATTEMPTS) {
                // Migrated from Kafka: @RetryableTopic handled retries automatically via separate
                // retry topics (e.g., payment-completed-events-retry-0, -retry-1, etc.).
                // MyKafka uses negativeAcknowledge(Duration) which re-delivers the same message
                // after the specified delay without creating separate retry streams.
                // This is a MyKafka-native feature not available in Apache Kafka.
                long delaySeconds = RETRY_DELAY_SECONDS * (long) Math.pow(2, retryCount);
                log.warn("Scheduling retry in {}s for paymentId={}", delaySeconds, event.getPaymentId());
                acknowledgment.negativeAcknowledge(Duration.ofSeconds(delaySeconds));
            } else {
                // Exhausted retries - acknowledge to move past this message.
                // The error handler will route it to the dead letter stream.
                log.error("Exhausted retries for payment event: paymentId={}, orderId={}. " +
                        "Message will be routed to dead letter stream.", event.getPaymentId(), event.getOrderId());
                throw e; // Let the error handler route to DLS
            }
        }
    }

    // -----------------------------------------------------------------------
    // ReassignmentCallback implementation
    // -----------------------------------------------------------------------

    /**
     * Migrated from Kafka: ConsumerRebalanceListener.onPartitionsAssigned()
     * → ReassignmentCallback.onPartitionsAssigned()
     *
     * TopicPartition → StreamPartition (uses streamName() instead of topic())
     */
    @Override
    public void onPartitionsAssigned(Collection<StreamPartition> partitions) {
        // Migrated from Kafka: TopicPartition → StreamPartition
        log.info("Partitions assigned to payment event consumer: {}", partitions);
        for (StreamPartition partition : partitions) {
            log.debug("Assigned: stream={}, partition={}", partition.streamName(), partition.partition());
        }
    }

    /**
     * Migrated from Kafka: ConsumerRebalanceListener.onPartitionsRevoked()
     * → ReassignmentCallback.onPartitionsRevoked()
     */
    @Override
    public void onPartitionsRevoked(Collection<StreamPartition> partitions) {
        // Migrated from Kafka: TopicPartition → StreamPartition
        log.info("Partitions revoked from payment event consumer: {}", partitions);
        for (StreamPartition partition : partitions) {
            log.debug("Revoked: stream={}, partition={}", partition.streamName(), partition.partition());
        }
    }
}
