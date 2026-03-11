package com.company.notification.service;

import com.company.notification.model.*;
import com.company.notification.producer.NotificationEventProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Core business logic for notification creation.
 *
 * <p>This service translates domain events into unified
 * {@link NotificationRequest} objects and delegates publishing to the
 * {@link NotificationEventProducer}. Each domain event type maps to a
 * specific notification template and delivery channel.
 *
 * <h3>Template Mapping</h3>
 * <table>
 *   <tr><th>Event</th><th>Template</th><th>Channel</th><th>Priority</th></tr>
 *   <tr><td>UserRegistered</td><td>welcome-email</td><td>EMAIL</td><td>NORMAL</td></tr>
 *   <tr><td>OrderStatusChanged (CONFIRMED)</td><td>order-confirmed</td><td>EMAIL</td><td>NORMAL</td></tr>
 *   <tr><td>OrderStatusChanged (SHIPPED)</td><td>order-shipped</td><td>PUSH</td><td>NORMAL</td></tr>
 *   <tr><td>OrderStatusChanged (DELIVERED)</td><td>order-delivered</td><td>PUSH</td><td>LOW</td></tr>
 *   <tr><td>OrderStatusChanged (CANCELLED)</td><td>order-cancelled</td><td>EMAIL</td><td>HIGH</td></tr>
 *   <tr><td>OrderStatusChanged (REFUNDED)</td><td>order-refunded</td><td>EMAIL</td><td>HIGH</td></tr>
 *   <tr><td>PaymentCompleted</td><td>payment-receipt</td><td>EMAIL</td><td>HIGH</td></tr>
 * </table>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final NotificationEventProducer producer;

    /**
     * Processes a user registration event and produces a welcome notification.
     *
     * <p>Welcome emails are sent via the standard (non-callback) path because
     * they are non-critical — a missing welcome email does not impact the
     * user's ability to use the platform.
     *
     * @param event         the user registration event
     * @param correlationId distributed tracing identifier
     */
    public void processUserRegistration(UserRegisteredEvent event, String correlationId) {
        log.info("[correlationId={}] Creating welcome notification for userId={}",
                correlationId, event.getUserId());

        Map<String, String> templateParams = new HashMap<>();
        templateParams.put("username", event.getUsername());
        templateParams.put("email", event.getEmail());
        templateParams.put("locale", event.getLocale() != null ? event.getLocale() : "en-US");

        NotificationRequest notification = buildNotification(
                event.getUserId(),
                NotificationRequest.Channel.EMAIL,
                "welcome-email",
                templateParams,
                NotificationRequest.Priority.NORMAL,
                correlationId
        );

        producer.send(notification);

        log.info("[correlationId={}] Welcome notification created: notificationId={}",
                correlationId, notification.getNotificationId());
    }

    /**
     * Processes an order status change event and produces the appropriate
     * notification based on the new status.
     *
     * <p>Different status transitions map to different templates, channels,
     * and priorities. Cancellation and refund notifications use the
     * {@link NotificationEventProducer#sendWithCallback} path because
     * delivery confirmation is important for these high-priority events.
     *
     * @param event         the order status change event
     * @param correlationId distributed tracing identifier
     */
    public void processOrderStatusChange(OrderStatusChangedEvent event, String correlationId) {
        log.info("[correlationId={}] Processing order status change: orderId={}, " +
                        "transition={}→{}",
                correlationId, event.getOrderId(),
                event.getOldStatus(), event.getNewStatus());

        Map<String, String> templateParams = new HashMap<>();
        templateParams.put("orderId", event.getOrderId());
        templateParams.put("oldStatus", event.getOldStatus());
        templateParams.put("newStatus", event.getNewStatus());

        // Determine notification properties based on the new status
        NotificationRequest.Channel channel;
        NotificationRequest.Priority priority;
        String templateId;

        switch (event.getNewStatus()) {
            case "CONFIRMED" -> {
                templateId = "order-confirmed";
                channel = NotificationRequest.Channel.EMAIL;
                priority = NotificationRequest.Priority.NORMAL;
            }
            case "SHIPPED" -> {
                templateId = "order-shipped";
                channel = NotificationRequest.Channel.PUSH;
                priority = NotificationRequest.Priority.NORMAL;
            }
            case "DELIVERED" -> {
                templateId = "order-delivered";
                channel = NotificationRequest.Channel.PUSH;
                priority = NotificationRequest.Priority.LOW;
            }
            case "CANCELLED" -> {
                templateId = "order-cancelled";
                channel = NotificationRequest.Channel.EMAIL;
                priority = NotificationRequest.Priority.HIGH;
            }
            case "REFUNDED" -> {
                templateId = "order-refunded";
                channel = NotificationRequest.Channel.EMAIL;
                priority = NotificationRequest.Priority.HIGH;
            }
            default -> {
                log.debug("[correlationId={}] No notification template for status '{}', skipping",
                        correlationId, event.getNewStatus());
                return;
            }
        }

        NotificationRequest notification = buildNotification(
                event.getUserId(),
                channel,
                templateId,
                templateParams,
                priority,
                correlationId != null ? correlationId : event.getCorrelationId()
        );

        // High-priority notifications use the callback path so we can
        // confirm delivery to the outbound topic.
        if (priority == NotificationRequest.Priority.HIGH) {
            producer.sendWithCallback(notification);
        } else {
            producer.send(notification);
        }

        log.info("[correlationId={}] Order notification created: notificationId={}, " +
                        "template={}, channel={}, priority={}",
                correlationId, notification.getNotificationId(),
                templateId, channel, priority);
    }

    /**
     * Processes a payment completion event and produces a payment receipt
     * notification.
     *
     * <p>Payment receipts are high-priority and sent to a specific partition
     * based on the user ID hash to ensure per-user ordering of financial
     * notifications.
     *
     * @param event     the payment completed event
     * @param partition Kafka partition the event was consumed from (logged for tracing)
     * @param offset    Kafka offset of the consumed event (logged for tracing)
     */
    public void processPaymentCompleted(PaymentCompletedEvent event,
                                        int partition, long offset) {
        log.info("Creating payment receipt notification: paymentId={}, orderId={}, " +
                        "userId={}, amount={} {}, sourcePartition={}, sourceOffset={}",
                event.getPaymentId(), event.getOrderId(), event.getUserId(),
                event.getAmount(), event.getCurrency(), partition, offset);

        Map<String, String> templateParams = new HashMap<>();
        templateParams.put("paymentId", event.getPaymentId());
        templateParams.put("orderId", event.getOrderId());
        templateParams.put("amount", event.getAmount() != null ? event.getAmount().toPlainString() : "0.00");
        templateParams.put("currency", event.getCurrency());

        NotificationRequest notification = buildNotification(
                event.getUserId(),
                NotificationRequest.Channel.EMAIL,
                "payment-receipt",
                templateParams,
                NotificationRequest.Priority.HIGH,
                null // payment events don't carry a correlation-id; generate one
        );

        // Route to a specific outbound partition for per-user ordering
        // of financial notifications. Uses a simple hash of the user ID.
        int targetPartition = Math.abs(event.getUserId().hashCode() % 6);
        producer.sendToPartition(notification, targetPartition);

        log.info("Payment receipt notification created: notificationId={}, " +
                        "targetPartition={}",
                notification.getNotificationId(), targetPartition);
    }

    /**
     * Factory method that builds a {@link NotificationRequest} with all
     * required fields populated.
     *
     * @param userId        target user
     * @param channel       delivery channel
     * @param templateId    notification template identifier
     * @param templateParams template variable substitutions
     * @param priority      delivery priority
     * @param correlationId tracing identifier (generated if null)
     * @return fully populated notification request
     */
    private NotificationRequest buildNotification(String userId,
                                                   NotificationRequest.Channel channel,
                                                   String templateId,
                                                   Map<String, String> templateParams,
                                                   NotificationRequest.Priority priority,
                                                   String correlationId) {
        return NotificationRequest.builder()
                .notificationId(UUID.randomUUID().toString())
                .userId(userId)
                .channel(channel)
                .templateId(templateId)
                .templateParams(templateParams)
                .priority(priority)
                .correlationId(correlationId != null ? correlationId : UUID.randomUUID().toString())
                .createdAt(Instant.now())
                .build();
    }
}
