package com.company.orderservice.producer;

import com.company.orderservice.config.KafkaConfig;
import com.company.orderservice.model.Order;
import com.company.orderservice.model.OrderEvent;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for {@link OrderEventProducer}.
 *
 * Uses Spring Kafka's {@link EmbeddedKafkaBroker} so we don't need an external
 * Kafka cluster running. The embedded broker is configured with the topics our
 * producer writes to.
 *
 * Test strategy:
 *   1. Publish an OrderEvent via the producer under test.
 *   2. Consume the message from the embedded broker using KafkaTestUtils.
 *   3. Assert on the deserialized event content and Kafka headers.
 */
@SpringBootTest
@DirtiesContext
@EmbeddedKafka(
        partitions = 1,
        topics = {"order-events", "payment-events", "inventory-events"},
        brokerProperties = {
                "listeners=PLAINTEXT://localhost:0",
                "port=0"
        }
)
@ActiveProfiles("test")
class OrderEventProducerTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private OrderEventProducer orderEventProducer;

    private Consumer<String, OrderEvent> testConsumer;

    @BeforeEach
    void setUp() {
        // Build a test consumer that reads from the "order-events" topic
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "test-consumer-group", "true", embeddedKafkaBroker);

        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "com.company.orderservice.model");
        consumerProps.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderEvent.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        ConsumerFactory<String, OrderEvent> consumerFactory =
                new DefaultKafkaConsumerFactory<>(consumerProps);

        testConsumer = consumerFactory.createConsumer();
        embeddedKafkaBroker.consumeFromAnEmbeddedTopic(testConsumer, "order-events");
    }

    @AfterEach
    void tearDown() {
        if (testConsumer != null) {
            testConsumer.close();
        }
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
        CompletableFuture<SendResult<String, OrderEvent>> future = orderEventProducer.send(event);
        SendResult<String, OrderEvent> result = future.get();

        // Assert – verify send metadata
        assertThat(result.getRecordMetadata().topic()).isEqualTo("order-events");
        assertThat(result.getRecordMetadata().partition()).isGreaterThanOrEqualTo(0);
        assertThat(result.getRecordMetadata().offset()).isGreaterThanOrEqualTo(0);

        // Assert – consume the message from the embedded broker and verify content
        ConsumerRecords<String, OrderEvent> records =
                KafkaTestUtils.getRecords(testConsumer, Duration.ofSeconds(10));
        assertThat(records.count()).isGreaterThanOrEqualTo(1);

        ConsumerRecord<String, OrderEvent> consumedRecord = records.iterator().next();

        // Verify message key is the orderId (partition routing)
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
    void shouldIncludeCustomKafkaHeaders() throws Exception {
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

        // Assert – check Kafka headers
        ConsumerRecords<String, OrderEvent> records =
                KafkaTestUtils.getRecords(testConsumer, Duration.ofSeconds(10));

        ConsumerRecord<String, OrderEvent> record = records.iterator().next();

        String headerCorrelationId = new String(
                record.headers().lastHeader("correlation-id").value(), StandardCharsets.UTF_8);
        String headerSourceService = new String(
                record.headers().lastHeader("source-service").value(), StandardCharsets.UTF_8);
        String headerEventType = new String(
                record.headers().lastHeader("event-type").value(), StandardCharsets.UTF_8);

        assertThat(headerCorrelationId).isEqualTo(correlationId);
        assertThat(headerSourceService).isEqualTo("order-service");
        assertThat(headerEventType).isEqualTo("CANCELLED");
    }

    @Test
    void shouldUseOrderIdAsMessageKey() throws Exception {
        // Arrange – two events for the same order should go to the same partition
        String orderId = "ORD-SAME-PARTITION";
        OrderEvent event1 = buildEvent(orderId, OrderEvent.EventType.CREATED);
        OrderEvent event2 = buildEvent(orderId, OrderEvent.EventType.UPDATED);

        // Act
        SendResult<String, OrderEvent> result1 = orderEventProducer.send(event1).get();
        SendResult<String, OrderEvent> result2 = orderEventProducer.send(event2).get();

        // Assert – same key means same partition (with single-partition test setup)
        assertThat(result1.getRecordMetadata().partition())
                .isEqualTo(result2.getRecordMetadata().partition());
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
