package com.company.notification;

import com.company.notification.config.MyKafkaConfig;
import com.company.notification.model.NotificationRequest;
import com.company.notification.model.OrderStatusChangedEvent;
import com.company.notification.model.PaymentCompletedEvent;
import com.company.notification.model.UserRegisteredEvent;
import com.company.notification.producer.NotificationEventProducer;
import com.company.notification.service.NotificationService;
import com.internal.mykafka.MessageHeaders;
import com.internal.mykafka.PublishResult;
import com.internal.mykafka.StreamMessage;
import com.internal.mykafka.spring.MyKafkaTemplate;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for the Notification Service MyKafka integration.
 *
 * Migrated from Kafka: NotificationServiceIntegrationTest.java
 *
 * Key migration changes:
 * - @EmbeddedKafka → @EmbeddedMyKafka (MyKafka test equivalent)
 * - EmbeddedKafkaBroker → EmbeddedMyKafkaBroker
 * - KafkaTestUtils → MyKafka test utilities (embeddedBroker.consumeOne(), etc.)
 * - Topic names → Stream names (following {domain}.{entity}.{event-type} convention)
 * - ConsumerRecord → StreamMessage
 * - SendResult → PublishResult
 * - Kafka Headers (byte[]) → MessageHeaders (String)
 * - result.getRecordMetadata().topic() → result.getStreamName()
 * - result.getRecordMetadata().offset() → result.getPosition()
 *
 * Uses @EmbeddedMyKafka from mykafka-test dependency to run an embedded
 * MyKafka broker for integration testing without external infrastructure.
 */
@SpringBootTest
@DirtiesContext
@EmbeddedMyKafka(
        streams = {
                "users.user.registered",
                "orders.order.status-changed",
                "payments.payment.completed",
                "notification.notification.outbound",
                "notification.notification.dead-letter"
        },
        partitions = 3
)
@ActiveProfiles("test")
class NotificationServiceIntegrationTest {

    // Migrated from Kafka: EmbeddedKafkaBroker → EmbeddedMyKafkaBroker
    @Autowired
    private EmbeddedMyKafkaBroker embeddedBroker;

    @Autowired
    private NotificationEventProducer notificationEventProducer;

    @Autowired
    private MyKafkaTemplate<String, Object> myKafkaTemplate;

    @Autowired
    private NotificationService notificationService;

    /**
     * Test that publishing a notification event works correctly.
     *
     * Migrated from Kafka: the original test used KafkaTestUtils.getRecords()
     * and ConsumerRecord assertions. Now uses embeddedBroker.consumeOne()
     * and StreamMessage assertions.
     */
    @Test
    void shouldPublishNotificationEvent() throws Exception {
        // Arrange
        String correlationId = UUID.randomUUID().toString();

        NotificationRequest notification = NotificationRequest.builder()
                .notificationId("NOTIF-001")
                .recipientId("USER-123")
                .recipientEmail("user@example.com")
                .type(NotificationRequest.NotificationType.EMAIL)
                .status(NotificationRequest.NotificationStatus.SENT)
                .subject("Test Notification")
                .body("This is a test notification")
                .templateId("test-template")
                .sourceEvent("test")
                .correlationId(correlationId)
                .createdAt(Instant.now())
                .sentAt(Instant.now())
                .build();

        // Act
        CompletableFuture<PublishResult> future = notificationEventProducer.send(notification, correlationId);
        PublishResult result = future.get();

        // Assert – verify publish metadata
        // Migrated from Kafka: result.getRecordMetadata().topic() → result.getStreamName()
        assertThat(result.getStreamName()).isEqualTo(MyKafkaConfig.STREAM_NOTIFICATION_OUTBOUND);
        assertThat(result.getPartition()).isGreaterThanOrEqualTo(0);
        // Migrated from Kafka: result.getRecordMetadata().offset() → result.getPosition()
        assertThat(result.getPosition()).isGreaterThanOrEqualTo(0);
        // MyKafka unique: each message gets a UUID messageId
        assertThat(result.getMessageId()).isNotNull();

        // Assert – consume from the embedded broker and verify content
        // Migrated from Kafka: KafkaTestUtils.getRecords(consumer, Duration) + ConsumerRecord
        // → embeddedBroker.consumeOne(streamName, Duration) returning StreamMessage
        StreamMessage<String, NotificationRequest> consumed = embeddedBroker.consumeOne(
                MyKafkaConfig.STREAM_NOTIFICATION_OUTBOUND,
                Duration.ofSeconds(10));

        assertThat(consumed).isNotNull();
        // Migrated from Kafka: consumedRecord.key() → consumed.key()
        assertThat(consumed.key()).isEqualTo("NOTIF-001");

        // Verify deserialized payload
        NotificationRequest consumedNotification = consumed.value();
        assertThat(consumedNotification.getNotificationId()).isEqualTo("NOTIF-001");
        assertThat(consumedNotification.getRecipientId()).isEqualTo("USER-123");
        assertThat(consumedNotification.getType()).isEqualTo(NotificationRequest.NotificationType.EMAIL);
        assertThat(consumedNotification.getSubject()).isEqualTo("Test Notification");
    }

    /**
     * Test that required mk-* headers are present on published messages.
     *
     * Migrated from Kafka: the original test extracted byte[] headers and converted
     * to String with charset. MyKafka headers are String values accessed directly.
     */
    @Test
    void shouldIncludeRequiredMyKafkaHeaders() throws Exception {
        // Arrange
        String correlationId = "CORR-" + UUID.randomUUID();

        NotificationRequest notification = NotificationRequest.builder()
                .notificationId("NOTIF-002")
                .recipientId("USER-456")
                .type(NotificationRequest.NotificationType.SMS)
                .status(NotificationRequest.NotificationStatus.SENT)
                .subject("Header Test")
                .body("Testing headers")
                .correlationId(correlationId)
                .createdAt(Instant.now())
                .build();

        // Act
        notificationEventProducer.send(notification, correlationId).get();

        // Assert – check MyKafka headers
        // Migrated from Kafka: headers were byte[] requiring charset conversion:
        //   new String(record.headers().lastHeader("correlation-id").value(), UTF_8)
        // MyKafka headers are String values accessed via message.headers().get()
        StreamMessage<String, NotificationRequest> consumed = embeddedBroker.consumeOne(
                MyKafkaConfig.STREAM_NOTIFICATION_OUTBOUND,
                Duration.ofSeconds(10));

        assertThat(consumed).isNotNull();

        // Verify required headers per CS-MSG-003, Section 4
        MessageHeaders headers = consumed.headers();
        assertThat(headers.get(MessageHeaders.HEADER_CORRELATION_ID)).isEqualTo(correlationId);
        assertThat(headers.get(MessageHeaders.HEADER_ORIGIN_SERVICE)).isEqualTo("notification-service");
        assertThat(headers.get(MessageHeaders.HEADER_TIMESTAMP)).isNotNull();
        assertThat(headers.get(MessageHeaders.HEADER_CONTENT_TYPE)).isEqualTo("application/json");
        assertThat(headers.get("mk-notification-type")).isEqualTo("SMS");
    }

    /**
     * Test that messages with the same key land on the same partition.
     *
     * Migrated from Kafka: result.getRecordMetadata().partition() → result.getPartition()
     */
    @Test
    void shouldRouteMessagesByNotificationId() throws Exception {
        // Arrange – two notifications with the same ID should go to the same partition
        String notificationId = "NOTIF-SAME-PARTITION";

        NotificationRequest notification1 = buildNotification(notificationId, "First");
        NotificationRequest notification2 = buildNotification(notificationId, "Second");

        // Act
        PublishResult result1 = notificationEventProducer.send(notification1, UUID.randomUUID().toString()).get();
        PublishResult result2 = notificationEventProducer.send(notification2, UUID.randomUUID().toString()).get();

        // Assert – same key means same partition
        // Migrated from Kafka: result.getRecordMetadata().partition() → result.getPartition()
        assertThat(result1.getPartition()).isEqualTo(result2.getPartition());
    }

    /**
     * Test that user registration events trigger welcome notification publishing.
     */
    @Test
    void shouldProcessUserRegisteredEventAndPublishNotification() throws Exception {
        // Arrange
        String correlationId = UUID.randomUUID().toString();

        UserRegisteredEvent userEvent = UserRegisteredEvent.builder()
                .userId("USER-789")
                .email("newuser@example.com")
                .firstName("Jane")
                .lastName("Doe")
                .locale("en-US")
                .registeredAt(Instant.now())
                .correlationId(correlationId)
                .build();

        // Build headers following MyKafka conventions
        MessageHeaders headers = MessageHeaders.builder()
                .correlationId(correlationId)
                .originService("user-service")
                .add(MessageHeaders.HEADER_TIMESTAMP, Instant.now().toString())
                .build();

        // Act – publish event to the users.user.registered stream (simulating the user-service)
        myKafkaTemplate.send(
                MyKafkaConfig.STREAM_USER_REGISTERED,
                userEvent.getUserId(),
                userEvent,
                headers
        ).get();

        // Assert – verify that a notification was published to the outbound stream
        StreamMessage<String, NotificationRequest> outbound = embeddedBroker.consumeOne(
                MyKafkaConfig.STREAM_NOTIFICATION_OUTBOUND,
                Duration.ofSeconds(15));

        assertThat(outbound).isNotNull();
        assertThat(outbound.value().getType()).isEqualTo(NotificationRequest.NotificationType.EMAIL);
        assertThat(outbound.value().getSubject()).contains("Welcome");
        assertThat(outbound.value().getRecipientId()).isEqualTo("USER-789");
    }

    // -----------------------------------------------------------------------
    // Helper
    // -----------------------------------------------------------------------

    private NotificationRequest buildNotification(String notificationId, String subject) {
        return NotificationRequest.builder()
                .notificationId(notificationId)
                .recipientId("USER-TEST")
                .type(NotificationRequest.NotificationType.EMAIL)
                .status(NotificationRequest.NotificationStatus.SENT)
                .subject(subject)
                .body("Test body")
                .correlationId(UUID.randomUUID().toString())
                .createdAt(Instant.now())
                .build();
    }
}
