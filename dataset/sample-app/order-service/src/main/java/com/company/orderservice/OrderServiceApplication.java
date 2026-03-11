package com.company.orderservice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Order Service Application
 *
 * Microservice responsible for the full order lifecycle. Publishes order events
 * to Kafka and consumes payment/inventory events to drive order state transitions.
 *
 * Kafka topics used:
 *   - order-events     (producer)  : publishes CREATED, UPDATED, CANCELLED events
 *   - payment-events   (consumer)  : listens for payment confirmations/failures
 *   - inventory-events (consumer)  : listens for inventory reservation results
 */
@SpringBootApplication
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
