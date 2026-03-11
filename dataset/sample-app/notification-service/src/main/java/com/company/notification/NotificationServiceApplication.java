package com.company.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Notification Aggregation Service
 *
 * This microservice sits at the centre of our event-driven architecture.
 * It subscribes to domain events produced by upstream services (user-service,
 * order-service, payment-service), applies notification logic (template
 * selection, channel routing, deduplication), and publishes unified
 * {@code NotificationRequest} events to the {@code notification-outbound}
 * topic for downstream delivery services to consume.
 *
 * <p>Key Kafka features exercised:
 * <ul>
 *   <li>Multiple consumer groups with independent offset management</li>
 *   <li>Batch and single-record consumption</li>
 *   <li>Manual acknowledgment for at-least-once delivery</li>
 *   <li>Retryable topics with exponential back-off</li>
 *   <li>Dead Letter Queue publishing for poison-pill messages</li>
 *   <li>Producer-side header injection and partitioned sends</li>
 *   <li>SASL_SSL security in production profile</li>
 * </ul>
 */
@SpringBootApplication
public class NotificationServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}
