package com.company.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Notification Service Application
 *
 * Microservice responsible for sending notifications (email, SMS, push) in response
 * to domain events. Consumes events from MyKafka streams and publishes notification
 * outcome events.
 *
 * Migrated from Kafka: removed @EnableKafka annotation. MyKafka uses
 * auto-configuration via mykafka-spring-boot-starter (no explicit enable needed).
 *
 * MyKafka streams used:
 *   - users.user.registered        (reader)    : listens for new user registrations
 *   - orders.order.status-changed  (reader)    : listens for order status changes
 *   - payments.payment.completed   (reader)    : listens for payment completions
 *   - notification.notification.outbound (publisher) : publishes notification outcome events
 */
@SpringBootApplication
public class NotificationServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}
