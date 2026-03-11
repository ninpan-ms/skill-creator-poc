package com.company.notification.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Domain event emitted by the order-service whenever an order transitions
 * between lifecycle states (e.g. PENDING → CONFIRMED → SHIPPED → DELIVERED).
 *
 * <p>The notification service only generates customer-facing notifications
 * for a subset of transitions (CONFIRMED, SHIPPED, DELIVERED, CANCELLED).
 * Internal transitions (e.g. PENDING → PROCESSING) are silently consumed
 * and discarded.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class OrderStatusChangedEvent {

    /** Unique order identifier. */
    private String orderId;

    /** Owner of the order — notification recipient. */
    private String userId;

    /** Previous order status before the transition. */
    private String oldStatus;

    /** New order status after the transition. */
    private String newStatus;

    /** Timestamp when the status change occurred (UTC). */
    private Instant changedAt;

    /**
     * End-to-end correlation identifier propagated across services.
     * Used for distributed tracing and log correlation.
     */
    private String correlationId;
}
