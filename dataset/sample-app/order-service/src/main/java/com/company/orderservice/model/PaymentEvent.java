package com.company.orderservice.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Inbound event consumed from the "payment-events" Kafka topic.
 *
 * Published by the payment-service after it finishes processing a charge
 * or refund. The order-service uses the status to advance the order state machine.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentEvent {

    private String paymentId;

    private String orderId;

    /**
     * Outcome of the payment attempt.
     */
    private PaymentStatus status;

    private BigDecimal amount;

    private Instant timestamp;

    public enum PaymentStatus {
        COMPLETED,
        FAILED,
        REFUNDED
    }
}
