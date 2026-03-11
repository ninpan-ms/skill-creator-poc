package com.company.notification.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Event representing an order status change.
 * Consumed from the "orders.order.status-changed" stream.
 *
 * No changes needed for MyKafka migration - this is a plain POJO.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderStatusChangedEvent {

    private String orderId;
    private String customerId;
    private String previousStatus;
    private String newStatus;
    private BigDecimal orderTotal;
    private Instant changedAt;
    private String correlationId;
}
