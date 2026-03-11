package com.company.orderservice.config;

import com.company.orderservice.model.OrderEvent;
import com.company.orderservice.model.PaymentEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka Configuration for the Order Service.
 *
 * Configures separate producer and consumer factories with JSON serialization.
 * Consumer uses MANUAL ack mode so we control offset commits after successful processing.
 *
 * Key design decisions:
 *   - Idempotent producer (enable.idempotence=true) to avoid duplicate publishes on retry.
 *   - Manual offset commit to guarantee at-least-once delivery semantics.
 *   - Error-handling deserializer wraps JsonDeserializer so poison-pill messages don't
 *     kill the consumer.
 *   - Separate consumer groups for payment and inventory listeners to allow independent
 *     scaling and offset management.
 */
@EnableKafka
@Configuration
public class KafkaConfig {

    // ---------------------------------------------------------------------------
    // Externalized properties (see application.yml)
    // ---------------------------------------------------------------------------

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.producer.acks:all}")
    private String producerAcks;

    @Value("${spring.kafka.producer.retries:3}")
    private int producerRetries;

    @Value("${spring.kafka.producer.properties.linger.ms:5}")
    private int lingerMs;

    @Value("${spring.kafka.producer.properties.batch.size:16384}")
    private int batchSize;

    @Value("${spring.kafka.consumer.auto-offset-reset:earliest}")
    private String autoOffsetReset;

    @Value("${spring.kafka.consumer.properties.max.poll.records:50}")
    private int maxPollRecords;

    @Value("${spring.kafka.consumer.properties.session.timeout.ms:30000}")
    private int sessionTimeoutMs;

    // ---------------------------------------------------------------------------
    // Producer configuration
    // ---------------------------------------------------------------------------

    /**
     * Builds the property map used by the Kafka producer. We enable idempotence
     * to ensure exactly-once semantics within a single partition.
     */
    @Bean
    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, producerAcks);
        props.put(ProducerConfig.RETRIES_CONFIG, producerRetries);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // Batching / throughput tuning
        props.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSize);

        // Safety: cap in-flight requests when idempotence is on
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        return props;
    }

    @Bean
    public ProducerFactory<String, OrderEvent> orderEventProducerFactory() {
        return new DefaultKafkaProducerFactory<>(producerConfigs());
    }

    /**
     * KafkaTemplate is the primary high-level API for sending messages.
     * Parameterized with String keys (orderId) and OrderEvent values.
     */
    @Bean
    public KafkaTemplate<String, OrderEvent> kafkaTemplate() {
        KafkaTemplate<String, OrderEvent> template =
                new KafkaTemplate<>(orderEventProducerFactory());
        // Default topic - can be overridden per-send
        template.setDefaultTopic("order-events");
        return template;
    }

    // ---------------------------------------------------------------------------
    // Consumer configuration – Payment events
    // ---------------------------------------------------------------------------

    /**
     * Base consumer properties shared across all consumer groups.
     */
    private Map<String, Object> baseConsumerConfigs(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);

        // Disable auto-commit – we commit manually after processing
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // Deserialization: wrap in ErrorHandlingDeserializer to handle poison pills
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class.getName());

        // Poll tuning
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, sessionTimeoutMs);

        return props;
    }

    /**
     * Consumer factory for payment events. Trusts the com.company.orderservice.model
     * package for JSON deserialization.
     */
    @Bean
    public ConsumerFactory<String, PaymentEvent> paymentEventConsumerFactory() {
        Map<String, Object> props = baseConsumerConfigs("order-service-payment-group");
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class.getName());
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.company.orderservice.model");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, PaymentEvent.class.getName());

        return new DefaultKafkaConsumerFactory<>(props);
    }

    /**
     * Listener container factory for payment event consumers.
     * Uses MANUAL ack mode and a DefaultErrorHandler with fixed-backoff retry.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentEvent> paymentKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, PaymentEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(paymentEventConsumerFactory());

        // Manual offset acknowledgement
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);

        // Retry failed records up to 3 times with 1-second intervals before sending to DLT
        factory.setCommonErrorHandler(
                new DefaultErrorHandler(new FixedBackOff(1000L, 3)));

        // Allow concurrent partition processing (one thread per partition)
        factory.setConcurrency(3);

        return factory;
    }

    // ---------------------------------------------------------------------------
    // Consumer configuration – Inventory events  (simpler, uses String values)
    // ---------------------------------------------------------------------------

    @Bean
    public ConsumerFactory<String, String> inventoryEventConsumerFactory() {
        Map<String, Object> props = baseConsumerConfigs("order-service-inventory-group");
        // Inventory service sends plain JSON strings; we deserialize in-code
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, StringDeserializer.class.getName());

        return new DefaultKafkaConsumerFactory<>(props);
    }

    /**
     * Listener container factory for inventory events.
     * Also uses manual commits but with simpler error handling.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> inventoryKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(inventoryEventConsumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.setCommonErrorHandler(
                new DefaultErrorHandler(new FixedBackOff(2000L, 2)));
        factory.setConcurrency(2);

        return factory;
    }
}
