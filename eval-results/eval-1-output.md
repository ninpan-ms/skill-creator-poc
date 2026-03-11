# Eval 1: Full Spring Boot Migration

## Summary

Migrated the `order-service` project from Apache Kafka to the internal MyKafka platform. The migration touched all four areas:

1. **Dependencies (pom.xml):** Removed `spring-kafka` and `spring-kafka-test`; added `mykafka-spring-boot-starter` (v2.4.1) and its test counterpart. Removed the `spring-kafka.version` property. Added the internal Maven repository.

2. **Configuration (application.yml):** Replaced the entire `spring.kafka.*` section with `mykafka.*` properties across all profiles (default, dev, prod). Updated port from 9092 to 9478, added required `namespace` and `auth` sections, mapped all producer/consumer/listener properties to their MyKafka equivalents, removed SSL/SASL config from prod profile, and switched the health indicator from `kafka` to `mykafka`. Updated logging package references.

3. **Java Code:**
   - **KafkaConfig.java** -- **Deleted entirely.** The `mykafka-spring-boot-starter` auto-configures publisher/reader factories and listener container factories from `application.yml`. The custom error handlers are now configured as beans in a minimal `MyKafkaErrorHandlerConfig.java` since the two listeners had different backoff settings.
   - **OrderEventProducer.java** -- Replaced `KafkaTemplate` with `MyKafkaTemplate`, `.send()` with `.write()`, `ProducerRecord`/`RecordHeader` with MyKafka's `Map<String, String>` headers approach, updated topic name to stream name (`orders.order-service.order-events`), changed `SendResult` to `WriteResult`, updated all header keys to use `mk-` prefix, and updated log messages to use MyKafka terminology (stream/position/publisher).
   - **PaymentEventConsumer.java** -- Replaced `@KafkaListener` with `@MyKafkaListener`, `topics` with `stream`, removed `containerFactory` reference, replaced `ConsumerRecord` usage with `MyKafkaRecord`, changed `Acknowledgment` import, removed `@Header` annotations for topic/partition/offset (now accessed via `record.*()` methods), updated the `extractHeader` helper for MyKafka's String-based headers, and updated all log messages.
   - **InventoryEventConsumer.java** -- Same listener annotation and acknowledgment migration as PaymentEventConsumer. Updated stream name, removed `containerFactory` reference, updated log terminology.

4. **Tests (OrderEventProducerTest.java):** Replaced `@EmbeddedKafka` with `@EnableMyKafkaTest`, replaced `EmbeddedKafkaBroker` with `MyKafkaTestSupport`, replaced `KafkaTestUtils` usage with `testSupport.read()`, removed manual `ConsumerFactory`/`Consumer` setup, updated assertions to use MyKafka record/result types, and updated header assertions to use String values instead of byte arrays.

## Migrated Files

### pom.xml
`order-service/pom.xml`
```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.1</version>
        <relativePath/>
    </parent>

    <groupId>com.company</groupId>
    <artifactId>order-service</artifactId>
    <version>1.4.0</version>
    <name>order-service</name>
    <description>Order Processing Microservice - handles order lifecycle events via MyKafka</description>

    <properties>
        <java.version>17</java.version>
        <mykafka.version>2.4.1</mykafka.version>
    </properties>

    <repositories>
        <repository>
            <id>company-internal</id>
            <url>https://nexus.internal.company.com/repository/maven-releases/</url>
        </repository>
    </repositories>

    <dependencies>
        <!-- Spring Boot Web (REST endpoints for order submission) -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>

        <!-- MyKafka Spring Boot Starter - core messaging dependency -->
        <dependency>
            <groupId>com.company.platform</groupId>
            <artifactId>mykafka-spring-boot-starter</artifactId>
            <version>${mykafka.version}</version>
        </dependency>

        <!-- Jackson for JSON serialization of messages -->
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.datatype</groupId>
            <artifactId>jackson-datatype-jsr310</artifactId>
        </dependency>

        <!-- Lombok to reduce boilerplate -->
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>

        <!-- Spring Boot Actuator for health checks (includes MyKafka health indicator) -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>

        <!-- ========== Test Dependencies ========== -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>

        <!-- MyKafka Test Support - provides in-memory MyKafka broker for integration tests -->
        <dependency>
            <groupId>com.company.platform</groupId>
            <artifactId>mykafka-spring-boot-starter-test</artifactId>
            <version>${mykafka.version}</version>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
                <configuration>
                    <excludes>
                        <exclude>
                            <groupId>org.projectlombok</groupId>
                            <artifactId>lombok</artifactId>
                        </exclude>
                    </excludes>
                </configuration>
            </plugin>
        </plugins>
    </build>

</project>
```

### KafkaConfig.java -- DELETED
`order-service/src/main/java/com/company/orderservice/config/KafkaConfig.java`

**This file is deleted.** The `mykafka-spring-boot-starter` auto-configures `MyKafkaTemplate`, reader factories, and listener container factories from `application.yml`. The custom `@EnableKafka`, `ProducerFactory`, `ConsumerFactory`, `ConcurrentKafkaListenerContainerFactory`, and `DefaultErrorHandler` beans are no longer needed.

Since the two listeners had different error handler backoff configurations, those are now handled via the `errorHandler` attribute on each `@MyKafkaListener` or via a dedicated configuration class. Below is an optional replacement config that provides named error handler beans:

### MyKafkaErrorHandlerConfig.java (NEW - replaces KafkaConfig.java)
`order-service/src/main/java/com/company/orderservice/config/MyKafkaErrorHandlerConfig.java`
```java
package com.company.orderservice.config;

import com.company.mykafka.spring.error.MyKafkaErrorHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

/**
 * MyKafka error handler configuration for the Order Service.
 *
 * Provides named error handler beans for the payment and inventory listeners,
 * which have different retry/backoff requirements. All other MyKafka configuration
 * (publisher, reader, listener container factories) is auto-configured by the
 * mykafka-spring-boot-starter from application.yml.
 */
@Configuration
public class MyKafkaErrorHandlerConfig {

    /**
     * Error handler for the payment event reader.
     * Retries up to 3 times with 1-second fixed backoff, then routes to DLS.
     */
    @Bean
    public MyKafkaErrorHandler paymentErrorHandler() {
        return MyKafkaErrorHandler.builder()
                .deadLetterStream("payments.payment-service.payment-events.dls")
                .backoff(Duration.ofSeconds(1), 3)
                .build();
    }

    /**
     * Error handler for the inventory event reader.
     * Retries up to 2 times with 2-second fixed backoff, then routes to DLS.
     */
    @Bean
    public MyKafkaErrorHandler inventoryErrorHandler() {
        return MyKafkaErrorHandler.builder()
                .deadLetterStream("inventory.inventory-service.inventory-events.dls")
                .backoff(Duration.ofSeconds(2), 2)
                .build();
    }
}
```

### OrderEventProducer.java
`order-service/src/main/java/com/company/orderservice/producer/OrderEventProducer.java`
```java
package com.company.orderservice.producer;

import com.company.orderservice.model.OrderEvent;
import com.company.mykafka.spring.core.MyKafkaTemplate;
import com.company.mykafka.spring.core.WriteResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes {@link OrderEvent} messages to the "orders.order-service.order-events" MyKafka stream.
 *
 * Uses {@link MyKafkaTemplate} with custom headers (mk-correlation-id, mk-origin-service)
 * that downstream readers use for tracing and routing.
 *
 * The write is asynchronous -- we attach callbacks to log success/failure but do
 * not block the calling thread.
 */
@Component
public class OrderEventProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventProducer.class);

    private static final String STREAM = "orders.order-service.order-events";
    private static final String SOURCE_SERVICE = "order-service";

    private final MyKafkaTemplate<String, OrderEvent> myKafkaTemplate;

    public OrderEventProducer(MyKafkaTemplate<String, OrderEvent> myKafkaTemplate) {
        this.myKafkaTemplate = myKafkaTemplate;
    }

    /**
     * Publish an order event to MyKafka.
     *
     * @param event the order event to publish
     * @return a CompletableFuture that completes when the node acknowledges the record
     */
    public CompletableFuture<WriteResult<String, OrderEvent>> send(OrderEvent event) {
        log.info("Publishing order event: type={}, orderId={}, correlationId={}",
                event.getEventType(), event.getOrderId(), event.getCorrelationId());

        // MyKafka headers are String -> String (not byte arrays)
        Map<String, String> headers = Map.of(
                "mk-correlation-id", event.getCorrelationId(),
                "mk-origin-service", SOURCE_SERVICE,
                "mk-event-type", event.getEventType().name(),
                "mk-timestamp", Instant.now().toString()
        );

        // Write asynchronously with the orderId as the message key (ensures
        // all events for the same order land on the same segment -> ordering guarantee)
        CompletableFuture<WriteResult<String, OrderEvent>> future =
                myKafkaTemplate.write(STREAM, event.getOrderId(), event, headers);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish order event: orderId={}, correlationId={}, error={}",
                        event.getOrderId(), event.getCorrelationId(), ex.getMessage(), ex);
            } else {
                log.info("Order event published successfully: orderId={}, stream={}, partition={}, position={}",
                        event.getOrderId(),
                        result.stream(),
                        result.partition(),
                        result.position());
            }
        });

        return future;
    }

    /**
     * Publish an order event and block until the node confirms receipt.
     * Used in transactional flows where we need confirmation before proceeding.
     *
     * @param event the order event to publish
     * @return the write result containing stream/partition/position metadata
     */
    public WriteResult<String, OrderEvent> sendSync(OrderEvent event) {
        try {
            return send(event).get();
        } catch (Exception e) {
            log.error("Synchronous write failed for orderId={}: {}",
                    event.getOrderId(), e.getMessage(), e);
            throw new RuntimeException("Failed to publish order event synchronously", e);
        }
    }
}
```

### PaymentEventConsumer.java
`order-service/src/main/java/com/company/orderservice/consumer/PaymentEventConsumer.java`
```java
package com.company.orderservice.consumer;

import com.company.orderservice.model.PaymentEvent;
import com.company.orderservice.service.OrderProcessingService;
import com.company.mykafka.spring.annotation.MyKafkaListener;
import com.company.mykafka.spring.support.Acknowledgment;
import com.company.mykafka.spring.support.MyKafkaRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Reads payment outcome events from the "payments.payment-service.payment-events" MyKafka stream.
 *
 * When payment-service finishes processing a charge, it publishes a
 * {@link PaymentEvent} with status COMPLETED, FAILED, or REFUNDED.
 * This reader drives the order state machine accordingly:
 *
 *   COMPLETED -> mark order CONFIRMED, publish UPDATED event
 *   FAILED    -> mark order PAYMENT_FAILED, publish CANCELLED event
 *   REFUNDED  -> mark order REFUNDED, publish UPDATED event
 *
 * Position management:
 *   Uses manual acknowledge mode. The position is committed only after successful
 *   processing, so a crash mid-processing will cause the message to be
 *   re-delivered (at-least-once semantics). The OrderProcessingService
 *   is idempotent to handle duplicates safely.
 */
@Component
public class PaymentEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventConsumer.class);

    private static final int MAX_RETRY_ATTEMPTS = 3;

    private final OrderProcessingService orderProcessingService;

    public PaymentEventConsumer(OrderProcessingService orderProcessingService) {
        this.orderProcessingService = orderProcessingService;
    }

    /**
     * Main MyKafka listener for payment events.
     *
     * The error handler bean "paymentErrorHandler" (defined in MyKafkaErrorHandlerConfig)
     * provides fixed-backoff retry and dead-letter-stream routing.
     */
    @MyKafkaListener(
            stream = "payments.payment-service.payment-events",
            groupId = "order-service-payment-group",
            errorHandler = "paymentErrorHandler"
    )
    public void onPaymentEvent(
            MyKafkaRecord<String, PaymentEvent> record,
            Acknowledgment acknowledgment) {

        PaymentEvent event = record.value();

        log.info("Received payment event: paymentId={}, orderId={}, status={}, " +
                        "stream={}, partition={}, position={}",
                event.getPaymentId(), event.getOrderId(), event.getStatus(),
                record.stream(), record.partition(), record.position());

        try {
            processWithRetry(event, 0);

            // Commit position only after successful processing
            acknowledgment.acknowledge();
            log.debug("Position committed: stream={}, partition={}, position={}",
                    record.stream(), record.partition(), record.position());

        } catch (Exception e) {
            log.error("Exhausted retries for payment event: paymentId={}, orderId={}. " +
                            "Message will be retried by the error handler or sent to DLS.",
                    event.getPaymentId(), event.getOrderId(), e);
            // Do NOT acknowledge -- the MyKafkaErrorHandler will handle
            // retries and eventually route to the dead-letter stream.
            throw e;
        }
    }

    /**
     * Retry wrapper with exponential-ish backoff for transient failures
     * (e.g. database timeout while updating order status).
     */
    private void processWithRetry(PaymentEvent event, int attempt) {
        try {
            orderProcessingService.handlePaymentResult(event);
        } catch (Exception e) {
            if (attempt < MAX_RETRY_ATTEMPTS) {
                long backoffMs = (long) Math.pow(2, attempt) * 500;
                log.warn("Payment event processing failed (attempt {}/{}), retrying in {}ms: {}",
                        attempt + 1, MAX_RETRY_ATTEMPTS, backoffMs, e.getMessage());
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted during retry backoff", ie);
                }
                processWithRetry(event, attempt + 1);
            } else {
                throw e;
            }
        }
    }

    /**
     * Utility to extract a custom header value from a MyKafkaRecord.
     * MyKafka headers are String -> String (no byte array conversion needed).
     */
    private String extractHeader(MyKafkaRecord<?, ?> record, String headerName) {
        // MyKafka lowercases all header keys automatically
        return record.headers().get(headerName.toLowerCase());
    }
}
```

### InventoryEventConsumer.java
`order-service/src/main/java/com/company/orderservice/consumer/InventoryEventConsumer.java`
```java
package com.company.orderservice.consumer;

import com.company.orderservice.service.OrderProcessingService;
import com.company.mykafka.spring.annotation.MyKafkaListener;
import com.company.mykafka.spring.support.Acknowledgment;
import com.company.mykafka.spring.support.MyKafkaRecord;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Reads inventory reservation results from the "inventory.inventory-service.inventory-events"
 * MyKafka stream.
 *
 * The inventory-service publishes events after attempting to reserve stock for an
 * order. This reader receives those results and updates the order accordingly:
 *
 *   status=RESERVED     -> mark order INVENTORY_RESERVED, proceed to shipping
 *   status=UNAVAILABLE  -> mark order INVENTORY_UNAVAILABLE, initiate refund
 *
 * This reader uses a different reader group ("order-service-inventory-group")
 * than the payment reader, so both can scale and be deployed independently.
 *
 * Note: The inventory-service publishes raw JSON strings (not typed objects), so
 * we deserialize manually with ObjectMapper. This is a common pattern when you
 * don't share model jars across services.
 */
@Component
public class InventoryEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventConsumer.class);

    private final OrderProcessingService orderProcessingService;
    private final ObjectMapper objectMapper;

    public InventoryEventConsumer(OrderProcessingService orderProcessingService,
                                  ObjectMapper objectMapper) {
        this.orderProcessingService = orderProcessingService;
        this.objectMapper = objectMapper;
    }

    /**
     * MyKafka listener for inventory events.
     *
     * The error handler bean "inventoryErrorHandler" (defined in MyKafkaErrorHandlerConfig)
     * provides fixed-backoff retry and dead-letter-stream routing.
     */
    @MyKafkaListener(
            stream = "inventory.inventory-service.inventory-events",
            groupId = "order-service-inventory-group",
            errorHandler = "inventoryErrorHandler"
    )
    public void onInventoryEvent(
            MyKafkaRecord<String, String> record,
            Acknowledgment acknowledgment) {

        String message = record.value();

        log.info("Received inventory event: stream={}, partition={}, position={}",
                record.stream(), record.partition(), record.position());
        log.debug("Inventory event payload: {}", message);

        try {
            JsonNode eventNode = objectMapper.readTree(message);

            String orderId = eventNode.get("orderId").asText();
            String status = eventNode.get("status").asText();
            int reservedQuantity = eventNode.has("reservedQuantity")
                    ? eventNode.get("reservedQuantity").asInt()
                    : 0;
            String warehouseId = eventNode.has("warehouseId")
                    ? eventNode.get("warehouseId").asText()
                    : "unknown";

            log.info("Processing inventory event: orderId={}, status={}, reservedQty={}, warehouse={}",
                    orderId, status, reservedQuantity, warehouseId);

            switch (status) {
                case "RESERVED":
                    orderProcessingService.handleInventoryReserved(orderId, reservedQuantity, warehouseId);
                    break;
                case "UNAVAILABLE":
                    orderProcessingService.handleInventoryUnavailable(orderId);
                    break;
                case "PARTIALLY_RESERVED":
                    log.warn("Partial inventory reservation for orderId={}, reserved={} items",
                            orderId, reservedQuantity);
                    orderProcessingService.handleInventoryPartialReservation(orderId, reservedQuantity);
                    break;
                default:
                    log.warn("Unknown inventory event status '{}' for orderId={}, skipping", status, orderId);
            }

            // Acknowledge only after successful processing
            acknowledgment.acknowledge();

        } catch (JsonProcessingException e) {
            log.error("Failed to parse inventory event JSON: {}", message, e);
            // Acknowledge bad messages to avoid blocking the reader.
            // In production, these would also be routed to the dead-letter stream by the error handler.
            acknowledgment.acknowledge();
        } catch (Exception e) {
            log.error("Error processing inventory event: {}", e.getMessage(), e);
            // Don't acknowledge -- let the error handler retry
            throw new RuntimeException("Failed to process inventory event", e);
        }
    }
}
```

### application.yml
`order-service/src/main/resources/application.yml`
```yaml
# =============================================================================
# Order Service Configuration
# =============================================================================
# This service uses MyKafka for asynchronous event-driven communication
# with payment-service and inventory-service.
# =============================================================================

server:
  port: 8081

spring:
  application:
    name: order-service

  # Jackson - register JSR-310 (java.time) module for Instant serialization
  jackson:
    serialization:
      write-dates-as-timestamps: false

# ---------------------------------------------------------------------------
# MyKafka Configuration
# ---------------------------------------------------------------------------
mykafka:
  endpoint: ${MYKAFKA_ENDPOINT:localhost:9478}
  namespace: ${MYKAFKA_NAMESPACE:dev-shared}
  client-id: ${spring.application.name}

  auth:
    enabled: ${MYKAFKA_AUTH_ENABLED:false}
    service-account-id: ${MYKAFKA_SERVICE_ACCOUNT_ID:}
    service-account-secret: ${MYKAFKA_SERVICE_ACCOUNT_SECRET:}
    token-endpoint: https://iam.internal.company.com/oauth2/token

  # Writer (publisher) settings - used by OrderEventProducer to publish order events
  writer:
    key-serializer: string
    value-serializer: json
    durability: full                    # was: acks=all
    max-retries: 3                      # was: retries
    idempotent: true
    linger-ms: 5
    batch-size-bytes: 16384             # 16KB batch size
    buffer-memory-bytes: 33554432       # 32MB send buffer
    max-block-ms: 5000
    write-timeout-ms: 120000

  # Reader settings - base config for all @MyKafkaListener beans
  reader:
    group-id: order-service-group
    key-deserializer: string
    value-deserializer: json
    initial-position: earliest          # was: auto-offset-reset
    auto-acknowledge: false             # was: enable-auto-commit (NOTE: default is false in MyKafka)
    max-batch-size: 50                  # was: max.poll.records
    session-timeout-ms: 30000
    heartbeat-interval-ms: 10000
    max-poll-interval-ms: 300000
    json:
      trusted-packages: "com.company.orderservice.model"

  # Listener defaults
  listener:
    acknowledge-mode: manual            # was: ack-mode
    concurrency: 3

  monitoring:
    metrics-enabled: true
    tracing-enabled: true

# Actuator - expose MyKafka health indicator
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics
  health:
    mykafka:
      enabled: true

# Logging
logging:
  level:
    com.company.orderservice: DEBUG
    com.company.mykafka: INFO

---
# =============================================================================
# Profile: dev (local development with MyKafka emulator)
# =============================================================================
spring:
  config:
    activate:
      on-profile: dev

mykafka:
  endpoint: localhost:9478
  namespace: local
  auth:
    enabled: false
  reader:
    session-timeout-ms: 15000

logging:
  level:
    com.company.orderservice: DEBUG
    com.company.mykafka: DEBUG

---
# =============================================================================
# Profile: prod (production MyKafka cluster)
# =============================================================================
spring:
  config:
    activate:
      on-profile: prod

mykafka:
  endpoint: mykafka-prod.internal.company.com:9478
  namespace: prod-us-east-1
  auth:
    enabled: true
    service-account-id: ${MYKAFKA_SERVICE_ACCOUNT_ID}
    service-account-secret: ${MYKAFKA_SERVICE_ACCOUNT_SECRET}
  writer:
    durability: full
    max-retries: 5
    linger-ms: 10
    batch-size-bytes: 32768
    idempotent: true
  reader:
    max-batch-size: 100
    session-timeout-ms: 45000
    heartbeat-interval-ms: 15000

logging:
  level:
    com.company.orderservice: INFO
    com.company.mykafka: WARN
```

### OrderEventProducerTest.java
`order-service/src/test/java/com/company/orderservice/producer/OrderEventProducerTest.java`
```java
package com.company.orderservice.producer;

import com.company.orderservice.model.Order;
import com.company.orderservice.model.OrderEvent;
import com.company.mykafka.spring.core.WriteResult;
import com.company.mykafka.spring.support.MyKafkaRecord;
import com.company.mykafka.spring.test.EnableMyKafkaTest;
import com.company.mykafka.spring.test.MyKafkaTestSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for {@link OrderEventProducer}.
 *
 * Uses MyKafka's {@link MyKafkaTestSupport} with an in-memory broker so we don't
 * need an external MyKafka cluster running. Streams are created explicitly in setUp().
 *
 * Test strategy:
 *   1. Publish an OrderEvent via the producer under test.
 *   2. Read the message from the in-memory broker using MyKafkaTestSupport.
 *   3. Assert on the deserialized event content and MyKafka headers.
 */
@SpringBootTest
@DirtiesContext
@EnableMyKafkaTest
class OrderEventProducerTest {

    @Autowired
    private MyKafkaTestSupport testSupport;

    @Autowired
    private OrderEventProducer orderEventProducer;

    @BeforeEach
    void setUp() {
        // Create streams used by this test in the in-memory broker
        testSupport.createStream("orders.order-service.order-events", 1);
        testSupport.createStream("payments.payment-service.payment-events", 1);
        testSupport.createStream("inventory.inventory-service.inventory-events", 1);
    }

    @Test
    void shouldPublishOrderCreatedEvent() throws Exception {
        // Arrange
        Order order = Order.builder()
                .id("ORD-001")
                .customerId("CUST-123")
                .items(List.of("SKU-A", "SKU-B"))
                .totalAmount(new BigDecimal("149.99"))
                .status(Order.OrderStatus.PENDING)
                .createdAt(Instant.now())
                .build();

        String correlationId = UUID.randomUUID().toString();

        OrderEvent event = OrderEvent.builder()
                .eventType(OrderEvent.EventType.CREATED)
                .orderId(order.getId())
                .order(order)
                .timestamp(Instant.now())
                .correlationId(correlationId)
                .build();

        // Act
        CompletableFuture<WriteResult<String, OrderEvent>> future = orderEventProducer.send(event);
        WriteResult<String, OrderEvent> result = future.get();

        // Assert - verify write metadata
        assertThat(result.stream()).isEqualTo("orders.order-service.order-events");
        assertThat(result.partition()).isGreaterThanOrEqualTo(0);
        // Note: position is an opaque token in MyKafka, not a numeric offset
        assertThat(result.position()).isNotNull();

        // Assert - read the message from the in-memory broker and verify content
        List<MyKafkaRecord<String, OrderEvent>> records =
                testSupport.read("orders.order-service.order-events", Duration.ofSeconds(10));
        assertThat(records).isNotEmpty();

        MyKafkaRecord<String, OrderEvent> consumedRecord = records.get(0);

        // Verify message key is the orderId (segment routing)
        assertThat(consumedRecord.key()).isEqualTo("ORD-001");

        // Verify deserialized event
        OrderEvent consumedEvent = consumedRecord.value();
        assertThat(consumedEvent.getEventType()).isEqualTo(OrderEvent.EventType.CREATED);
        assertThat(consumedEvent.getOrderId()).isEqualTo("ORD-001");
        assertThat(consumedEvent.getCorrelationId()).isEqualTo(correlationId);
        assertThat(consumedEvent.getOrder().getCustomerId()).isEqualTo("CUST-123");
        assertThat(consumedEvent.getOrder().getTotalAmount())
                .isEqualByComparingTo(new BigDecimal("149.99"));
        assertThat(consumedEvent.getOrder().getItems()).containsExactly("SKU-A", "SKU-B");
    }

    @Test
    void shouldIncludeCustomMyKafkaHeaders() throws Exception {
        // Arrange
        String correlationId = "CORR-" + UUID.randomUUID();
        OrderEvent event = OrderEvent.builder()
                .eventType(OrderEvent.EventType.CANCELLED)
                .orderId("ORD-002")
                .order(Order.builder()
                        .id("ORD-002")
                        .customerId("CUST-456")
                        .items(List.of("SKU-C"))
                        .totalAmount(new BigDecimal("29.99"))
                        .status(Order.OrderStatus.CANCELLED)
                        .createdAt(Instant.now())
                        .build())
                .timestamp(Instant.now())
                .correlationId(correlationId)
                .build();

        // Act
        orderEventProducer.send(event).get();

        // Assert - check MyKafka headers (String -> String, all keys lowercased)
        List<MyKafkaRecord<String, OrderEvent>> records =
                testSupport.read("orders.order-service.order-events", Duration.ofSeconds(10));

        MyKafkaRecord<String, OrderEvent> record = records.get(0);

        // MyKafka headers are String values (not byte arrays) and keys are lowercased
        String headerCorrelationId = record.headers().get("mk-correlation-id");
        String headerSourceService = record.headers().get("mk-origin-service");
        String headerEventType = record.headers().get("mk-event-type");

        assertThat(headerCorrelationId).isEqualTo(correlationId);
        assertThat(headerSourceService).isEqualTo("order-service");
        assertThat(headerEventType).isEqualTo("CANCELLED");
    }

    @Test
    void shouldUseOrderIdAsMessageKey() throws Exception {
        // Arrange - two events for the same order should go to the same segment
        String orderId = "ORD-SAME-PARTITION";
        OrderEvent event1 = buildEvent(orderId, OrderEvent.EventType.CREATED);
        OrderEvent event2 = buildEvent(orderId, OrderEvent.EventType.UPDATED);

        // Act
        WriteResult<String, OrderEvent> result1 = orderEventProducer.send(event1).get();
        WriteResult<String, OrderEvent> result2 = orderEventProducer.send(event2).get();

        // Assert - same key means same partition (with single-segment test setup)
        assertThat(result1.partition())
                .isEqualTo(result2.partition());
    }

    // -----------------------------------------------------------------------
    // Helper
    // -----------------------------------------------------------------------

    private OrderEvent buildEvent(String orderId, OrderEvent.EventType eventType) {
        return OrderEvent.builder()
                .eventType(eventType)
                .orderId(orderId)
                .order(Order.builder()
                        .id(orderId)
                        .customerId("CUST-TEST")
                        .items(List.of("SKU-X"))
                        .totalAmount(new BigDecimal("10.00"))
                        .status(Order.OrderStatus.PENDING)
                        .createdAt(Instant.now())
                        .build())
                .timestamp(Instant.now())
                .correlationId(UUID.randomUUID().toString())
                .build();
    }
}
```

## Migration Notes

### Critical Pitfalls Addressed

1. **Port changed from 9092 to 9478** -- All endpoint references now use the correct MyKafka Spring Boot Starter port (9478), not the old Kafka port (9092).

2. **Auto-acknowledge default is flipped** -- The original code explicitly set `enable-auto-commit: false` and used manual acknowledgment, so this maps cleanly to `auto-acknowledge: false` in MyKafka. No behavioral change needed.

3. **Headers migrated from byte[] to String** -- The `OrderEventProducer` previously used `RecordHeader` with `getBytes(UTF_8)` byte arrays. Now uses `Map<String, String>` directly. Header keys also updated to use the `mk-` prefix per company messaging standards.

4. **Header key case sensitivity** -- MyKafka lowercases all header keys. The `extractHeader` utility in `PaymentEventConsumer` now explicitly lowercases the key before lookup. Test assertions also updated.

5. **Stream naming convention enforced** -- All topic names converted to the `{domain}.{entity}.{event-type}` pattern:
   - `order-events` -> `orders.order-service.order-events`
   - `payment-events` -> `payments.payment-service.payment-events`
   - `inventory-events` -> `inventory.inventory-service.inventory-events`

6. **SSL/SASL removed from prod profile** -- The production profile previously had `security.protocol: SSL` and truststore/keystore config. These are replaced by MyKafka's token-based auth (`auth.enabled: true` with service account credentials).

7. **ErrorHandlingDeserializer removed** -- The original `KafkaConfig` wrapped deserializers in `ErrorHandlingDeserializer` for poison-pill handling. MyKafka handles this internally in the reader, so it's no longer needed.

8. **`@EnableKafka` removed** -- The `mykafka-spring-boot-starter` auto-enables listener support.

9. **Session timeout preserved** -- The original code used 30s session timeout (Kafka default). MyKafka defaults to 10s, which could cause rebalance storms. We explicitly set `session-timeout-ms: 30000` in the config to preserve the original behavior.

10. **Position is opaque** -- The test previously asserted `offset >= 0` as a numeric value. Since MyKafka positions are opaque tokens (not numeric), the assertion was changed to `isNotNull()`.

### Follow-up Items

- **Verify stream names with the platform team.** The stream names used (`orders.order-service.*`, `payments.payment-service.*`, `inventory.inventory-service.*`) follow the naming convention but the domain names (`orders`, `payments`, `inventory`) must be from the approved domain registry.

- **Register service account.** The production profile requires a MyKafka service account (`MYKAFKA_SERVICE_ACCOUNT_ID` and `MYKAFKA_SERVICE_ACCOUNT_SECRET` env vars). These must be provisioned through the internal IAM service.

- **Create dead-letter streams.** The error handlers reference DLS streams (`*.dls`). These need to be created in the MyKafka cluster before deployment.

- **Update Docker Compose.** If the project has a `docker-compose.yml` with Zookeeper + Kafka containers for local dev, replace them with the MyKafka emulator image (`nexus.internal.company.com/mykafka-local:2.4.1-emulator`) or use the compatibility shim.

- **Update monitoring dashboards.** Metric names change from `kafka.consumer.*` / `kafka.producer.*` to `mykafka.consumer.*` / `mykafka.producer.*`. Update Grafana dashboards and alerts accordingly.

- **Check transitive dependencies.** Run `mvn dependency:tree | grep kafka` to ensure no other dependency transitively pulls in `spring-kafka` or `kafka-clients`, which would cause classpath conflicts with the MyKafka starter.

- **Test with `application-test.yml`.** If the project has a test profile YAML, it may still reference `spring.kafka.*` properties. Ensure it's updated to `mykafka.*` or removed (since `@EnableMyKafkaTest` handles test configuration automatically).
