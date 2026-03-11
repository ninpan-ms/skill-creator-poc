package com.company.notification.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Represents a notification to be sent or that has been sent.
 * Published to the "notification.notification.outbound" stream.
 *
 * No changes needed for MyKafka migration - this is a plain POJO.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class NotificationRequest {

    public enum NotificationType {
        EMAIL, SMS, PUSH
    }

    public enum NotificationStatus {
        PENDING, SENT, FAILED, RETRY
    }

    private String notificationId;
    private String recipientId;
    private String recipientEmail;
    private NotificationType type;
    private NotificationStatus status;
    private String subject;
    private String body;
    private String templateId;
    private String sourceEvent;
    private String correlationId;
    private Instant createdAt;
    private Instant sentAt;
}
