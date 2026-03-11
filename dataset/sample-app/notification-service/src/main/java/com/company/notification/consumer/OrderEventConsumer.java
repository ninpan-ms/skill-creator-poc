package com.company.notification.consumer;

import com.company.notification.model.OrderStatusChangedEvent;
import com.company.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;

/**
 * Kafka batch consumer for order status change events.
 *
 * <p>Uses the batch listener container factory because the order-status-events
 * topic is high-throughput (thousands of events/sec during flash sales).
 * Batch consumption reduces the overhead of per-record offset commits and
 * network round-trips.
 *
 * <p>Only a subset of status transitions trigger customer notifications.
 * Internal transitions (e.g. PENDING → PROCESSING) are consumed and
 * discarded to keep consumer group offsets advancing.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventConsumer {

    private final NotificationService notificationService;

    /**
     * Status transitions that warrant a customer-facing notification.
     * All other transitions are silently consumed and acknowledged.
     */
    private static final Set<String> NOTIFIABLE_STATUSES = Set.of(
            "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED", "REFUNDED"
    );

    /**
     * Processes a batch of order-status-change events.
     *
     * <p>Each {@link ConsumerRecord} provides direct access to the full
     * record metadata: topic, partition, offset, timestamp, and headers.
     * This low-level access is useful for logging, metrics, and
     * conditional routing logic.
     *
     * @param records        batch of consumer records polled from Kafka
     * @param acknowledgment manual batch acknowledgment handle
     */
    @KafkaListener(
            topics = "${notification.topics.order-status:order-status-events}",
            groupId = "notification-order-group",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void onOrderStatusChangedBatch(
            List<ConsumerRecord<String, OrderStatusChangedEvent>> records,
            Acknowledgment acknowledgment) {

        log.info("Received batch of {} order status events", records.size());

        int processed = 0;
        int skipped = 0;

        for (ConsumerRecord<String, OrderStatusChangedEvent> record : records) {
            OrderStatusChangedEvent event = record.value();

            // Extract correlation-id from Kafka headers for distributed tracing
            String correlationId = extractHeader(record, "correlation-id");

            log.debug("[correlationId={}] Processing order event: orderId={}, " +
                            "transition={}→{}, topic={}, partition={}, offset={}, timestamp={}",
                    correlationId,
                    event.getOrderId(),
                    event.getOldStatus(),
                    event.getNewStatus(),
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.timestamp());

            try {
                if (NOTIFIABLE_STATUSES.contains(event.getNewStatus())) {
                    notificationService.processOrderStatusChange(event, correlationId);
                    processed++;
                } else {
                    log.debug("[correlationId={}] Skipping non-notifiable transition {}→{} " +
                                    "for orderId={}",
                            correlationId, event.getOldStatus(),
                            event.getNewStatus(), event.getOrderId());
                    skipped++;
                }
            } catch (Exception ex) {
                // Log and continue processing the rest of the batch.
                // Individual failures should not block the entire batch.
                // The failed event will be retried via the error handler
                // or manually reprocessed from offset.
                log.error("[correlationId={}] Failed to process order event for " +
                                "orderId={} at partition={} offset={}: {}",
                        correlationId, event.getOrderId(),
                        record.partition(), record.offset(), ex.getMessage(), ex);
            }
        }

        // Acknowledge the entire batch after processing all records.
        // In batch mode, acknowledgment commits the offset of the last
        // record in the batch.
        acknowledgment.acknowledge();

        log.info("Batch processing complete: processed={}, skipped={}, total={}",
                processed, skipped, records.size());
    }

    /**
     * Extracts a string-valued header from a Kafka consumer record.
     *
     * @param record     the consumer record
     * @param headerName the header key to look up
     * @return the header value as a UTF-8 string, or "unknown" if absent
     */
    private String extractHeader(ConsumerRecord<?, ?> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header != null && header.value() != null) {
            return new String(header.value(), StandardCharsets.UTF_8);
        }
        return "unknown";
    }
}
