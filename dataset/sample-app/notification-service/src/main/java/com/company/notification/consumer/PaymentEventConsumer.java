package com.company.notification.consumer;

import com.company.notification.model.PaymentCompletedEvent;
import com.company.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.Map;

/**
 * Kafka consumer for payment-completed events with retry and rebalance handling.
 *
 * <p>This consumer demonstrates two advanced Kafka patterns:
 * <ul>
 *   <li><b>Retryable processing</b> — transient failures (e.g. downstream
 *       service timeout) are retried with exponential back-off before the
 *       message is sent to the DLQ.</li>
 *   <li><b>Rebalance awareness</b> — implements {@link ConsumerSeekAware}
 *       to log partition assignments and revocations. In production this
 *       hook is used to flush in-flight state (e.g. partial aggregations)
 *       when partitions move between consumers.</li>
 * </ul>
 *
 * <p>Payment notifications are high-priority because customers expect
 * immediate confirmation after a successful payment.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentEventConsumer implements ConsumerSeekAware {

    private final NotificationService notificationService;

    /**
     * Processes a single payment-completed event.
     *
     * <p>Uses {@link ConsumerRecord} to access the full record metadata
     * including topic, partition, offset, and headers. The
     * {@code @Retryable} annotation provides application-level retries
     * with exponential back-off (1s → 2s → 4s) before the Spring Kafka
     * error handler takes over.
     *
     * @param record         the raw consumer record with metadata
     * @param acknowledgment manual acknowledgment handle
     */
    @KafkaListener(
            topics = "${notification.topics.payment-completed:payment-completed-events}",
            groupId = "notification-payment-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    @Retryable(
            maxAttempts = 3,
            backoff = @Backoff(delay = 1000, multiplier = 2)
    )
    public void onPaymentCompleted(
            ConsumerRecord<String, PaymentCompletedEvent> record,
            Acknowledgment acknowledgment) {

        PaymentCompletedEvent event = record.value();

        log.info("Received PaymentCompletedEvent: paymentId={}, orderId={}, userId={}, " +
                        "amount={} {}, topic={}, partition={}, offset={}, timestamp={}",
                event.getPaymentId(),
                event.getOrderId(),
                event.getUserId(),
                event.getAmount(),
                event.getCurrency(),
                record.topic(),
                record.partition(),
                record.offset(),
                record.timestamp());

        try {
            notificationService.processPaymentCompleted(event, record.partition(), record.offset());

            acknowledgment.acknowledge();

            log.debug("Acknowledged PaymentCompletedEvent: paymentId={} at partition={} offset={}",
                    event.getPaymentId(), record.partition(), record.offset());

        } catch (Exception ex) {
            log.error("Failed to process PaymentCompletedEvent: paymentId={} at " +
                            "partition={} offset={}: {}",
                    event.getPaymentId(), record.partition(), record.offset(),
                    ex.getMessage(), ex);
            throw ex;
        }
    }

    // =========================================================================
    // ConsumerSeekAware — Rebalance Callbacks
    // =========================================================================

    /**
     * Called when partitions are assigned to this consumer after a rebalance.
     *
     * <p>Logs the new partition assignment for operational visibility.
     * In a stateful consumer (e.g. one maintaining local aggregation state),
     * this hook would be used to initialize state from a changelog topic
     * or local store.
     */
    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments,
                                     ConsumerSeekCallback callback) {
        if (!assignments.isEmpty()) {
            log.info("Payment consumer: partitions assigned — {}", assignments.keySet());
        }
    }

    /**
     * Called when partitions are revoked from this consumer during a rebalance.
     *
     * <p>Logs the revoked partitions. A production implementation might
     * flush pending notifications or commit intermediate state here to
     * prevent duplicate processing after the rebalance completes.
     */
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        if (!partitions.isEmpty()) {
            log.warn("Payment consumer: partitions revoked — {}. " +
                    "Flushing any in-flight processing state.", partitions);
        }
    }
}
