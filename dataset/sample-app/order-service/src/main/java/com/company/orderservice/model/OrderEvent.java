package com.company.orderservice.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Event envelope published to the "order-events" Kafka topic.
 *
 * Every state change in the order lifecycle is expressed as an OrderEvent.
 * Downstream services (payment-service, inventory-service, notification-service)
 * consume these events to trigger their own workflows.
 *
 * The correlationId ties together all events that belong to a single business
 * transaction, making distributed tracing easier across services.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    /**
     * Discriminator for the type of order lifecycle transition.
     */
    private EventType eventType;

    private String orderId;

    /**
     * Full order snapshot at the time the event was emitted.
     */
    private Order order;

    private Instant timestamp;

    /**
     * Correlation ID propagated across all services involved in processing
     * this order. Typically set to the original request ID from the API gateway.
     */
    private String correlationId;

    public enum EventType {
        CREATED,
        UPDATED,
        CANCELLED
    }
}
