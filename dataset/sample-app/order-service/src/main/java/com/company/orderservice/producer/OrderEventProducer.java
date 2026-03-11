package com.company.orderservice.producer;

import com.company.orderservice.model.OrderEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes {@link OrderEvent} messages to the "order-events" Kafka topic.
 *
 * Uses {@link ProducerRecord} directly so we can attach custom Kafka headers
 * (correlation-id, source-service) that downstream consumers use for tracing
 * and routing.
 *
 * The send is asynchronous – we attach callbacks to log success/failure but do
 * not block the calling thread.
 */
@Component
public class OrderEventProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventProducer.class);

    private static final String TOPIC = "order-events";
    private static final String SOURCE_SERVICE = "order-service";

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public OrderEventProducer(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Publish an order event to Kafka.
     *
     * @param event the order event to publish
     * @return a CompletableFuture that completes when the broker acknowledges the record
     */
    public CompletableFuture<SendResult<String, OrderEvent>> send(OrderEvent event) {
        log.info("Publishing order event: type={}, orderId={}, correlationId={}",
                event.getEventType(), event.getOrderId(), event.getCorrelationId());

        // Build a ProducerRecord with the orderId as the message key (ensures
        // all events for the same order land on the same partition → ordering guarantee)
        ProducerRecord<String, OrderEvent> record =
                new ProducerRecord<>(TOPIC, event.getOrderId(), event);

        // Attach tracing / routing headers
        record.headers().add(
                new RecordHeader("correlation-id",
                        event.getCorrelationId().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(
                new RecordHeader("source-service",
                        SOURCE_SERVICE.getBytes(StandardCharsets.UTF_8)));
        record.headers().add(
                new RecordHeader("event-type",
                        event.getEventType().name().getBytes(StandardCharsets.UTF_8)));

        // Send asynchronously and attach logging callbacks
        CompletableFuture<SendResult<String, OrderEvent>> future = kafkaTemplate.send(record);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish order event: orderId={}, correlationId={}, error={}",
                        event.getOrderId(), event.getCorrelationId(), ex.getMessage(), ex);
            } else {
                log.info("Order event published successfully: orderId={}, topic={}, partition={}, offset={}",
                        event.getOrderId(),
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        return future;
    }

    /**
     * Publish an order event and block until the broker confirms receipt.
     * Used in transactional flows where we need confirmation before proceeding.
     *
     * @param event the order event to publish
     * @return the send result containing topic/partition/offset metadata
     */
    public SendResult<String, OrderEvent> sendSync(OrderEvent event) {
        try {
            return send(event).get();
        } catch (Exception e) {
            log.error("Synchronous send failed for orderId={}: {}",
                    event.getOrderId(), e.getMessage(), e);
            throw new RuntimeException("Failed to publish order event synchronously", e);
        }
    }
}
