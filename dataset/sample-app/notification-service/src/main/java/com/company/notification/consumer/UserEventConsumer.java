package com.company.notification.consumer;

import com.company.notification.model.UserRegisteredEvent;
import com.company.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Kafka consumer for user registration events.
 *
 * <p>Listens to the {@code user-registered-events} topic and triggers
 * welcome notifications for newly registered users. Uses manual
 * acknowledgment to ensure the offset is only committed after the
 * notification event has been successfully published.
 *
 * <p>Header extraction demonstrates how correlation identifiers and
 * source metadata are propagated across service boundaries via Kafka
 * record headers.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class UserEventConsumer {

    private final NotificationService notificationService;

    /**
     * Processes a single user-registration event.
     *
     * <p>The {@code @Header} annotations extract Kafka record headers
     * injected by the upstream user-service. The {@code required = false}
     * flag prevents failures when headers are absent (e.g. in test
     * scenarios or older message formats).
     *
     * @param event         deserialized registration event payload
     * @param correlationId distributed tracing correlation ID (may be null)
     * @param sourceService name of the producing service (may be null)
     * @param partition     Kafka partition the record was consumed from
     * @param offset        offset of the record within the partition
     * @param acknowledgment manual acknowledgment handle
     */
    @KafkaListener(
            topics = "${notification.topics.user-registered:user-registered-events}",
            groupId = "notification-user-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onUserRegistered(
            @Payload UserRegisteredEvent event,
            @Header(name = "correlation-id", required = false) String correlationId,
            @Header(name = "source-service", required = false) String sourceService,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        log.info("[correlationId={}] Received UserRegisteredEvent: userId={}, email={}, " +
                        "source={}, partition={}, offset={}",
                correlationId, event.getUserId(), event.getEmail(),
                sourceService, partition, offset);

        try {
            notificationService.processUserRegistration(event, correlationId);

            // Only acknowledge after successful processing to guarantee
            // at-least-once delivery. If the service crashes before this
            // point, the message will be re-delivered on restart.
            acknowledgment.acknowledge();

            log.debug("[correlationId={}] Acknowledged UserRegisteredEvent for userId={}",
                    correlationId, event.getUserId());

        } catch (Exception ex) {
            // Do NOT acknowledge — the error handler / retry mechanism will
            // re-deliver the message or route it to the DLQ.
            log.error("[correlationId={}] Failed to process UserRegisteredEvent for userId={}: {}",
                    correlationId, event.getUserId(), ex.getMessage(), ex);
            throw ex;
        }
    }
}
