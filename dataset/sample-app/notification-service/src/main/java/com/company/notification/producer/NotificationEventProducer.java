package com.company.notification.producer;

import com.company.notification.model.NotificationRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

/**
 * Produces notification events to the {@code notification-outbound} Kafka topic.
 *
 * <p>Each outbound record includes custom headers for routing and tracing:
 * <ul>
 *   <li>{@code correlation-id} — end-to-end tracing identifier</li>
 *   <li>{@code source-service} — identifies this service as the producer</li>
 *   <li>{@code notification-channel} — delivery channel (EMAIL/SMS/PUSH)</li>
 *   <li>{@code priority} — delivery priority (HIGH/NORMAL/LOW)</li>
 * </ul>
 *
 * <p>Three send modes are supported:
 * <ol>
 *   <li>{@link #send} — fire-and-forget with headers</li>
 *   <li>{@link #sendToPartition} — explicit partition targeting (e.g. for
 *       per-user affinity)</li>
 *   <li>{@link #sendWithCallback} — asynchronous send with completion callback
 *       for monitoring and alerting</li>
 * </ol>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${notification.topics.outbound:notification-outbound}")
    private String outboundTopic;

    @Value("${notification.producer.source-service:notification-service}")
    private String sourceService;

    /**
     * Sends a notification event with custom headers.
     *
     * <p>Uses {@link ProducerRecord} directly (rather than the simplified
     * {@code KafkaTemplate.send(topic, key, value)}) to attach custom
     * headers that downstream consumers use for routing and tracing.
     *
     * @param notification the notification request to publish
     */
    public void send(NotificationRequest notification) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(
                outboundTopic,
                null,                              // partition (let partitioner decide)
                notification.getUserId(),          // key (ensures per-user ordering)
                notification                       // value
        );

        // Attach routing and tracing headers
        addStandardHeaders(record, notification);

        kafkaTemplate.send(record);

        log.info("Published notification: notificationId={}, userId={}, channel={}, " +
                        "priority={}, correlationId={}",
                notification.getNotificationId(),
                notification.getUserId(),
                notification.getChannel(),
                notification.getPriority(),
                notification.getCorrelationId());
    }

    /**
     * Sends a notification event to a specific Kafka partition.
     *
     * <p>Explicit partition targeting is used when the downstream topology
     * requires affinity — e.g. all notifications for a VIP customer are
     * routed to a dedicated partition consumed by a high-priority
     * delivery pipeline.
     *
     * @param notification the notification request to publish
     * @param partition    target partition number
     */
    public void sendToPartition(NotificationRequest notification, int partition) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(
                outboundTopic,
                partition,                         // explicit partition
                notification.getUserId(),          // key
                notification                       // value
        );

        addStandardHeaders(record, notification);

        kafkaTemplate.send(record);

        log.info("Published notification to partition {}: notificationId={}, userId={}, " +
                        "channel={}",
                partition,
                notification.getNotificationId(),
                notification.getUserId(),
                notification.getChannel());
    }

    /**
     * Sends a notification event with an asynchronous completion callback.
     *
     * <p>The returned {@link CompletableFuture} resolves when the broker
     * acknowledges the write. The {@code whenComplete} callback logs
     * success/failure and can be extended to update metrics or trigger
     * compensating actions on failure.
     *
     * @param notification the notification request to publish
     * @return future that completes when the broker acknowledges the record
     */
    public CompletableFuture<SendResult<String, Object>> sendWithCallback(
            NotificationRequest notification) {

        ProducerRecord<String, Object> record = new ProducerRecord<>(
                outboundTopic,
                null,
                notification.getUserId(),
                notification
        );

        addStandardHeaders(record, notification);

        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(record);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish notification: notificationId={}, userId={}, " +
                                "error={}",
                        notification.getNotificationId(),
                        notification.getUserId(),
                        ex.getMessage(), ex);
            } else {
                var metadata = result.getRecordMetadata();
                log.info("Notification published successfully: notificationId={}, " +
                                "topic={}, partition={}, offset={}",
                        notification.getNotificationId(),
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset());
            }
        });

        return future;
    }

    /**
     * Attaches standard headers to every outbound producer record.
     *
     * <p>These headers enable:
     * <ul>
     *   <li><b>correlation-id:</b> end-to-end distributed tracing</li>
     *   <li><b>source-service:</b> provenance tracking</li>
     *   <li><b>notification-channel:</b> topic-level routing in downstream
     *       delivery services</li>
     *   <li><b>priority:</b> QoS differentiation in delivery pipelines</li>
     * </ul>
     */
    private void addStandardHeaders(ProducerRecord<String, Object> record,
                                    NotificationRequest notification) {
        record.headers().add(new RecordHeader(
                "correlation-id",
                safeBytes(notification.getCorrelationId())));
        record.headers().add(new RecordHeader(
                "source-service",
                sourceService.getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader(
                "notification-channel",
                safeBytes(notification.getChannel() != null
                        ? notification.getChannel().name() : "UNKNOWN")));
        record.headers().add(new RecordHeader(
                "priority",
                safeBytes(notification.getPriority() != null
                        ? notification.getPriority().name() : "NORMAL")));
    }

    /**
     * Safely converts a nullable string to UTF-8 bytes.
     * Returns an empty byte array for null input to avoid NPEs in headers.
     */
    private byte[] safeBytes(String value) {
        return value != null
                ? value.getBytes(StandardCharsets.UTF_8)
                : new byte[0];
    }
}
