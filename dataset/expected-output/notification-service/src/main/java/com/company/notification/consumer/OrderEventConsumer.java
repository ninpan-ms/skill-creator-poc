package com.company.notification.consumer;

import com.company.notification.config.MyKafkaConfig;
import com.company.notification.model.OrderStatusChangedEvent;
import com.company.notification.service.NotificationService;
import com.internal.mykafka.MessageBatch;
import com.internal.mykafka.StreamMessage;
import com.internal.mykafka.spring.MyKafkaAcknowledgment;
import com.internal.mykafka.spring.MyKafkaBatchListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Consumes order status change events in batch mode from the
 * "orders.order.status-changed" MyKafka stream.
 *
 * Processes batches of order events to efficiently send bulk notifications
 * (e.g., order confirmation, shipping notification, delivery notification).
 *
 * Migrated from Kafka: OrderEventConsumer.java
 *
 * Key migration changes:
 * - @KafkaListener(batch = "true") → @MyKafkaBatchListener (separate annotation in MyKafka)
 * - List<ConsumerRecord<String, OrderStatusChangedEvent>> → MessageBatch<String, OrderStatusChangedEvent>
 * - Iteration: for (ConsumerRecord<...> record : records) → for (StreamMessage<...> msg : batch)
 * - record.offset() → msg.position()
 * - record.topic() → msg.streamName()
 * - record.headers().lastHeader("x").value() (byte[]) → msg.headers().get("x") (String)
 * - Batch acknowledgment via MyKafkaAcknowledgment.acknowledge() after full batch processing
 * - Reader group naming follows {service-name}-{function}-group convention (CS-MSG-003, Section 6)
 */
@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    private final NotificationService notificationService;

    public OrderEventConsumer(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    /**
     * Batch listener for order status change events.
     *
     * Migrated from Kafka: @KafkaListener(topics = "order-status-events",
     *     groupId = "notification-service-order-group", batch = "true",
     *     containerFactory = "batchKafkaListenerContainerFactory")
     *
     * MyKafka uses a dedicated @MyKafkaBatchListener annotation instead of a batch flag.
     * The method receives a MessageBatch which implements Iterable<StreamMessage>.
     */
    @MyKafkaBatchListener(
            streams = MyKafkaConfig.STREAM_ORDER_STATUS_CHANGED,
            readerGroup = "notification-service-order-group",
            concurrency = 2,
            maxBatchSize = 100,
            errorHandler = "myKafkaErrorHandler"
    )
    public void onOrderStatusChanged(MessageBatch<String, OrderStatusChangedEvent> batch,
                                     MyKafkaAcknowledgment acknowledgment) {

        log.info("Received batch of {} order status change events", batch.size());

        if (batch.isEmpty()) {
            return;
        }

        int successCount = 0;
        int failCount = 0;

        // Migrated from Kafka: was for (ConsumerRecord<String, OrderStatusChangedEvent> record : records)
        // Now iterates over StreamMessage instances from the MessageBatch
        for (StreamMessage<String, OrderStatusChangedEvent> msg : batch) {
            try {
                OrderStatusChangedEvent event = msg.value();

                // Migrated from Kafka: header access was byte[] requiring charset conversion.
                // MyKafka headers return String values directly.
                String correlationId = msg.headers().get("mk-correlation-id");

                // Migrated from Kafka: record.offset() → msg.position(), record.topic() → msg.streamName()
                log.debug("Processing order event: orderId={}, newStatus={}, stream={}, partition={}, position={}, correlationId={}",
                        event.getOrderId(), event.getNewStatus(),
                        msg.streamName(), msg.partition(), msg.position(),
                        correlationId);

                notificationService.sendOrderStatusNotification(event, correlationId);
                successCount++;

            } catch (Exception e) {
                failCount++;
                // Migrated from Kafka: msg.position() was record.offset()
                log.error("Failed to process order event at position {}: {}",
                        msg.position(), e.getMessage(), e);
                // Continue processing the rest of the batch - failed messages
                // will be handled by the error handler / DLS pattern
            }
        }

        log.info("Order event batch processing complete: success={}, failed={}, total={}",
                successCount, failCount, batch.size());

        // Migrated from Kafka: batch acknowledgment pattern is the same concept,
        // but uses MyKafkaAcknowledgment which commits "positions" (not "offsets")
        acknowledgment.acknowledge();
    }
}
