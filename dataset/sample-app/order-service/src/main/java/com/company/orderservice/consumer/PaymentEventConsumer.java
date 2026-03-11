package com.company.orderservice.consumer;

import com.company.orderservice.model.PaymentEvent;
import com.company.orderservice.service.OrderProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Consumes payment outcome events from the "payment-events" Kafka topic.
 *
 * When payment-service finishes processing a charge, it publishes a
 * {@link PaymentEvent} with status COMPLETED, FAILED, or REFUNDED.
 * This consumer drives the order state machine accordingly:
 *
 *   COMPLETED -> mark order CONFIRMED, publish UPDATED event
 *   FAILED    -> mark order PAYMENT_FAILED, publish CANCELLED event
 *   REFUNDED  -> mark order REFUNDED, publish UPDATED event
 *
 * Offset management:
 *   Uses MANUAL ack mode. The offset is committed only after successful
 *   processing, so a crash mid-processing will cause the message to be
 *   re-delivered (at-least-once semantics). The OrderProcessingService
 *   is idempotent to handle duplicates safely.
 */
@Component
public class PaymentEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventConsumer.class);

    private static final int MAX_RETRY_ATTEMPTS = 3;

    private final OrderProcessingService orderProcessingService;

    public PaymentEventConsumer(OrderProcessingService orderProcessingService) {
        this.orderProcessingService = orderProcessingService;
    }

    /**
     * Main Kafka listener for payment events.
     *
     * The containerFactory reference points to the bean defined in KafkaConfig
     * which sets MANUAL ack mode and JSON deserialization for PaymentEvent.
     */
    @KafkaListener(
            topics = "payment-events",
            groupId = "order-service-payment-group",
            containerFactory = "paymentKafkaListenerContainerFactory"
    )
    public void onPaymentEvent(
            @Payload PaymentEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        log.info("Received payment event: paymentId={}, orderId={}, status={}, " +
                        "topic={}, partition={}, offset={}",
                event.getPaymentId(), event.getOrderId(), event.getStatus(),
                topic, partition, offset);

        try {
            processWithRetry(event, 0);

            // Commit offset only after successful processing
            acknowledgment.acknowledge();
            log.debug("Offset committed: topic={}, partition={}, offset={}", topic, partition, offset);

        } catch (Exception e) {
            log.error("Exhausted retries for payment event: paymentId={}, orderId={}. " +
                            "Message will be retried by the error handler or sent to DLT.",
                    event.getPaymentId(), event.getOrderId(), e);
            // Do NOT acknowledge – the DefaultErrorHandler in KafkaConfig will handle
            // retries and eventually route to a dead-letter topic if configured.
            throw e;
        }
    }

    /**
     * Retry wrapper with exponential-ish backoff for transient failures
     * (e.g. database timeout while updating order status).
     */
    private void processWithRetry(PaymentEvent event, int attempt) {
        try {
            orderProcessingService.handlePaymentResult(event);
        } catch (Exception e) {
            if (attempt < MAX_RETRY_ATTEMPTS) {
                long backoffMs = (long) Math.pow(2, attempt) * 500;
                log.warn("Payment event processing failed (attempt {}/{}), retrying in {}ms: {}",
                        attempt + 1, MAX_RETRY_ATTEMPTS, backoffMs, e.getMessage());
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted during retry backoff", ie);
                }
                processWithRetry(event, attempt + 1);
            } else {
                throw e;
            }
        }
    }

    /**
     * Utility to extract a custom header value from a Kafka ConsumerRecord.
     * Used when we need to read tracing headers added by the payment-service.
     */
    private String extractHeader(ConsumerRecord<?, ?> record, String headerName) {
        var header = record.headers().lastHeader(headerName);
        if (header != null) {
            return new String(header.value(), StandardCharsets.UTF_8);
        }
        return null;
    }
}
