package com.company.notification.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Domain event emitted by the payment-service after a payment is
 * successfully captured and settled. Triggers a payment confirmation
 * notification to the customer.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class PaymentCompletedEvent {

    /** Unique payment transaction identifier. */
    private String paymentId;

    /** Associated order identifier — links the payment to an order. */
    private String orderId;

    /** Customer who made the payment. */
    private String userId;

    /** Payment amount (precision-safe for financial calculations). */
    private BigDecimal amount;

    /** ISO 4217 currency code (e.g. "USD", "EUR", "GBP"). */
    private String currency;

    /** Timestamp when the payment was completed (UTC). */
    private Instant completedAt;
}
