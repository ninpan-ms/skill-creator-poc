package com.company.notification.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.Map;

/**
 * Unified notification request published to the {@code notification-outbound}
 * topic. Downstream delivery services (email-sender, sms-gateway,
 * push-dispatcher) consume from this topic and perform the actual delivery.
 *
 * <p>This model decouples notification creation from notification delivery,
 * allowing independent scaling and retry logic for each delivery channel.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class NotificationRequest {

    /** Unique notification identifier (UUID). */
    private String notificationId;

    /** Target user for the notification. */
    private String userId;

    /** Delivery channel. */
    private Channel channel;

    /**
     * Template identifier used by downstream renderers to select the
     * correct notification template (e.g. "welcome-email", "order-shipped").
     */
    private String templateId;

    /**
     * Key-value pairs injected into the template placeholders.
     * Example: {"username": "Alice", "orderId": "ORD-12345"}
     */
    private Map<String, String> templateParams;

    /** Delivery priority — HIGH notifications bypass batching in delivery services. */
    private Priority priority;

    /**
     * End-to-end correlation identifier for distributed tracing.
     * Propagated from the originating domain event.
     */
    private String correlationId;

    /** Timestamp when this notification request was created (UTC). */
    private Instant createdAt;

    /**
     * Notification delivery channels.
     */
    public enum Channel {
        EMAIL, SMS, PUSH
    }

    /**
     * Notification delivery priority levels.
     */
    public enum Priority {
        HIGH, NORMAL, LOW
    }
}
