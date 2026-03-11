package com.company.orderservice.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * Core domain model representing a customer order.
 *
 * This object is embedded inside {@link OrderEvent} when published to the
 * "order-events" Kafka topic, so it must be JSON-serializable via Jackson.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Order {

    private String id;

    private String customerId;

    /**
     * Ordered item SKUs with quantities. Kept as simple strings here;
     * a production system would reference an OrderLineItem entity.
     */
    private List<String> items;

    private BigDecimal totalAmount;

    /**
     * Lifecycle status driven by Kafka events:
     *   PENDING  -> CONFIRMED  (payment success)
     *   PENDING  -> CANCELLED  (payment failure / user cancel)
     *   CONFIRMED -> SHIPPED   (inventory reserved + dispatched)
     */
    private OrderStatus status;

    private Instant createdAt;

    public enum OrderStatus {
        PENDING,
        CONFIRMED,
        PAYMENT_FAILED,
        INVENTORY_RESERVED,
        INVENTORY_UNAVAILABLE,
        SHIPPED,
        CANCELLED,
        REFUNDED
    }
}
