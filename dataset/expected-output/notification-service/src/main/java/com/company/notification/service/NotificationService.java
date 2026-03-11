package com.company.notification.service;

import com.company.notification.model.NotificationRequest;
import com.company.notification.model.OrderStatusChangedEvent;
import com.company.notification.model.PaymentCompletedEvent;
import com.company.notification.model.UserRegisteredEvent;
import com.company.notification.producer.NotificationEventProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Core business logic for the notification service.
 *
 * Handles incoming domain events and creates appropriate notifications.
 * This service is called by MyKafka consumers when events arrive and
 * uses the producer to publish notification outcome events.
 *
 * Migrated from Kafka: NotificationService.java
 *
 * Minimal changes needed - business logic stays the same.
 * Only the producer call signatures were updated to include mk-correlation-id
 * header propagation (CS-MSG-003, Section 4 requirement).
 */
@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationEventProducer notificationEventProducer;

    // In-memory store for tracking sent notifications - replace with a repository in production
    private final Map<String, NotificationRequest> notificationStore = new ConcurrentHashMap<>();

    public NotificationService(NotificationEventProducer notificationEventProducer) {
        this.notificationEventProducer = notificationEventProducer;
    }

    // -----------------------------------------------------------------------
    // Welcome notification (user registration)
    // -----------------------------------------------------------------------

    /**
     * Send a welcome email notification to a newly registered user.
     *
     * @param event the user registration event
     * @param correlationId the mk-correlation-id propagated from the incoming message
     */
    public void sendWelcomeNotification(UserRegisteredEvent event, String correlationId) {
        log.info("Preparing welcome notification for userId={}, email={}",
                event.getUserId(), event.getEmail());

        NotificationRequest notification = NotificationRequest.builder()
                .notificationId(UUID.randomUUID().toString())
                .recipientId(event.getUserId())
                .recipientEmail(event.getEmail())
                .type(NotificationRequest.NotificationType.EMAIL)
                .status(NotificationRequest.NotificationStatus.PENDING)
                .subject("Welcome to Our Platform, " + event.getFirstName() + "!")
                .body(buildWelcomeEmailBody(event))
                .templateId("welcome-email-v2")
                .sourceEvent("users.user.registered")
                .correlationId(correlationId)
                .createdAt(Instant.now())
                .build();

        // Simulate sending the email
        sendNotification(notification);

        // Migrated from Kafka: producer call now includes correlationId for
        // mk-correlation-id header propagation (CS-MSG-003, Section 4)
        notificationEventProducer.send(notification, correlationId);
    }

    // -----------------------------------------------------------------------
    // Order status notification
    // -----------------------------------------------------------------------

    /**
     * Send a notification about an order status change.
     *
     * @param event the order status change event
     * @param correlationId the mk-correlation-id propagated from the incoming message
     */
    public void sendOrderStatusNotification(OrderStatusChangedEvent event, String correlationId) {
        log.info("Preparing order status notification: orderId={}, newStatus={}",
                event.getOrderId(), event.getNewStatus());

        String subject = buildOrderStatusSubject(event);
        String body = buildOrderStatusBody(event);

        NotificationRequest notification = NotificationRequest.builder()
                .notificationId(UUID.randomUUID().toString())
                .recipientId(event.getCustomerId())
                .type(NotificationRequest.NotificationType.EMAIL)
                .status(NotificationRequest.NotificationStatus.PENDING)
                .subject(subject)
                .body(body)
                .templateId("order-status-" + event.getNewStatus().toLowerCase())
                .sourceEvent("orders.order.status-changed")
                .correlationId(correlationId)
                .createdAt(Instant.now())
                .build();

        sendNotification(notification);

        // Migrated from Kafka: producer call now includes correlationId for
        // mk-correlation-id header propagation
        notificationEventProducer.send(notification, correlationId);
    }

    // -----------------------------------------------------------------------
    // Payment confirmation notification
    // -----------------------------------------------------------------------

    /**
     * Send a payment confirmation/receipt notification.
     *
     * @param event the payment completed event
     * @param correlationId the mk-correlation-id propagated from the incoming message
     */
    public void sendPaymentConfirmationNotification(PaymentCompletedEvent event, String correlationId) {
        log.info("Preparing payment confirmation notification: paymentId={}, orderId={}, amount={} {}",
                event.getPaymentId(), event.getOrderId(), event.getAmount(), event.getCurrency());

        NotificationRequest notification = NotificationRequest.builder()
                .notificationId(UUID.randomUUID().toString())
                .recipientId(event.getCustomerId())
                .type(NotificationRequest.NotificationType.EMAIL)
                .status(NotificationRequest.NotificationStatus.PENDING)
                .subject("Payment Confirmed - Order " + event.getOrderId())
                .body(buildPaymentConfirmationBody(event))
                .templateId("payment-confirmation-v1")
                .sourceEvent("payments.payment.completed")
                .correlationId(correlationId)
                .createdAt(Instant.now())
                .build();

        sendNotification(notification);

        // Migrated from Kafka: producer call now includes correlationId for
        // mk-correlation-id header propagation
        notificationEventProducer.send(notification, correlationId);
    }

    // -----------------------------------------------------------------------
    // Internal notification sending (simulated)
    // -----------------------------------------------------------------------

    private void sendNotification(NotificationRequest notification) {
        // In a real implementation, this would call an email service, SMS gateway, etc.
        log.info("Sending {} notification: id={}, recipient={}, subject={}",
                notification.getType(), notification.getNotificationId(),
                notification.getRecipientId(), notification.getSubject());

        notification.setStatus(NotificationRequest.NotificationStatus.SENT);
        notification.setSentAt(Instant.now());
        notificationStore.put(notification.getNotificationId(), notification);

        log.info("Notification sent successfully: id={}", notification.getNotificationId());
    }

    // -----------------------------------------------------------------------
    // Template builders
    // -----------------------------------------------------------------------

    private String buildWelcomeEmailBody(UserRegisteredEvent event) {
        return String.format(
                "Hello %s %s,\n\nWelcome to our platform! Your account has been created successfully.\n\n" +
                        "User ID: %s\nRegistered: %s\n\nThank you for joining us!",
                event.getFirstName(), event.getLastName(),
                event.getUserId(), event.getRegisteredAt());
    }

    private String buildOrderStatusSubject(OrderStatusChangedEvent event) {
        return switch (event.getNewStatus().toUpperCase()) {
            case "CONFIRMED" -> "Order Confirmed - " + event.getOrderId();
            case "SHIPPED" -> "Your Order Has Shipped - " + event.getOrderId();
            case "DELIVERED" -> "Order Delivered - " + event.getOrderId();
            case "CANCELLED" -> "Order Cancelled - " + event.getOrderId();
            default -> "Order Update - " + event.getOrderId();
        };
    }

    private String buildOrderStatusBody(OrderStatusChangedEvent event) {
        return String.format(
                "Your order %s has been updated.\n\nPrevious status: %s\nNew status: %s\n" +
                        "Order total: %s\nUpdated: %s",
                event.getOrderId(), event.getPreviousStatus(), event.getNewStatus(),
                event.getOrderTotal(), event.getChangedAt());
    }

    private String buildPaymentConfirmationBody(PaymentCompletedEvent event) {
        return String.format(
                "Payment confirmed!\n\nPayment ID: %s\nOrder: %s\nAmount: %s %s\n" +
                        "Payment method: %s\nDate: %s",
                event.getPaymentId(), event.getOrderId(),
                event.getAmount(), event.getCurrency(),
                event.getPaymentMethod(), event.getCompletedAt());
    }

    // -----------------------------------------------------------------------
    // Query methods
    // -----------------------------------------------------------------------

    /**
     * Retrieve a notification by ID (used by REST controllers / tests).
     */
    public NotificationRequest getNotification(String notificationId) {
        return notificationStore.get(notificationId);
    }
}
