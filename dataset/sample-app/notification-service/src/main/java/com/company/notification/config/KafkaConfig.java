package com.company.notification.config;

import com.company.notification.handler.KafkaErrorHandler;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Kafka infrastructure configuration.
 *
 * <p>This class wires up the full Kafka stack used by the notification service:
 * <ul>
 *   <li><b>Producer:</b> JSON-serialized values with automatic {@code source-service}
 *       header injection on every outbound message.</li>
 *   <li><b>Consumer:</b> {@link ErrorHandlingDeserializer} wrapping
 *       {@link JsonDeserializer} so that malformed messages are caught before
 *       they reach business logic and can be routed to the DLQ.</li>
 *   <li><b>Listener containers:</b> Two factories — a default single-record
 *       factory with manual acknowledgment, and a batch factory for
 *       high-throughput topics like order-status-events.</li>
 *   <li><b>Error handling:</b> {@link DeadLetterPublishingRecoverer} publishes
 *       failed records to {@code notification-dlq} after retries are exhausted.
 *       A custom {@link KafkaErrorHandler} adds error metadata headers.</li>
 *   <li><b>Topic management:</b> {@link KafkaAdmin} auto-creates required
 *       topics on startup (dev/test environments).</li>
 * </ul>
 */
@Slf4j
@Configuration
@EnableKafka
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.auto-offset-reset:earliest}")
    private String autoOffsetReset;

    @Value("${spring.kafka.listener.concurrency:3}")
    private int listenerConcurrency;

    @Value("${notification.topics.dlq:notification-dlq}")
    private String dlqTopic;

    @Value("${notification.topics.outbound:notification-outbound}")
    private String outboundTopic;

    @Value("${notification.producer.source-service:notification-service}")
    private String sourceService;

    // =========================================================================
    // Producer Configuration
    // =========================================================================

    /**
     * Producer properties tuned for reliability.
     * <p>{@code acks=all} combined with {@code enable.idempotence=true} ensures
     * that outbound notification events are not lost or duplicated.
     */
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000);

        DefaultKafkaProducerFactory<String, Object> factory =
                new DefaultKafkaProducerFactory<>(props);

        // Inject a "source-service" header into every outbound record so that
        // downstream consumers can trace which service produced the message.
        factory.setProducerRecordInterceptor((record, producer) -> {
            record.headers().add("source-service",
                    sourceService.getBytes(StandardCharsets.UTF_8));
            return record;
        });

        return factory;
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(producerFactory());
        template.setDefaultTopic(outboundTopic);
        template.setObservationEnabled(true); // Micrometer tracing support
        log.info("KafkaTemplate configured with default topic [{}]", outboundTopic);
        return template;
    }

    // =========================================================================
    // Consumer Configuration
    // =========================================================================

    /**
     * Consumer factory with {@link ErrorHandlingDeserializer} wrapping
     * {@link JsonDeserializer}.
     *
     * <p>When the broker delivers a message whose payload cannot be
     * deserialized (poison pill), the {@code ErrorHandlingDeserializer}
     * captures the raw bytes and the exception, then passes them to the
     * configured error handler instead of crashing the consumer.
     */
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, autoOffsetReset);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        // Outer deserializer: catches deserialization errors
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);

        // Delegate deserializers: actual deserialization logic
        props.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);

        // JsonDeserializer settings
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.company.notification.model");
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);

        // Consumer tuning — these values balance throughput with liveness
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300_000);
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30_000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 10_000);

        return new DefaultKafkaConsumerFactory<>(props);
    }

    // =========================================================================
    // Listener Container Factories
    // =========================================================================

    /**
     * Default single-record listener factory.
     *
     * <p>Uses MANUAL acknowledgment so that the application controls exactly
     * when offsets are committed. This prevents data loss if the consumer
     * crashes after polling but before processing completes.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(listenerConcurrency);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.setCommonErrorHandler(defaultErrorHandler());
        log.info("Default KafkaListenerContainerFactory created [concurrency={}, ack=MANUAL]",
                listenerConcurrency);
        return factory;
    }

    /**
     * Batch listener factory for high-throughput topics.
     *
     * <p>The order-status-events topic can produce thousands of events per
     * second during peak hours. Batch consumption amortizes the overhead of
     * network round-trips and offset commits.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> batchKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(listenerConcurrency);
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        factory.setCommonErrorHandler(defaultErrorHandler());
        log.info("Batch KafkaListenerContainerFactory created [concurrency={}, ack=MANUAL, batch=true]",
                listenerConcurrency);
        return factory;
    }

    // =========================================================================
    // Error Handling & DLQ
    // =========================================================================

    /**
     * Routes fatally-failed records to the dead-letter queue topic.
     *
     * <p>The recoverer preserves the original record headers and appends
     * error metadata (exception class, message, stack trace) so that
     * operators can diagnose failures from the DLQ consumer.
     */
    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer() {
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(kafkaTemplate(),
                        // Always route failed records to the DLQ topic regardless
                        // of the original topic/partition.
                        (record, ex) -> new org.apache.kafka.common.TopicPartition(dlqTopic, -1));
        recoverer.setHeadersFunction((consumerRecord, ex) -> {
            // The default headers added by Spring are sufficient; we just
            // ensure the original source-service header is preserved.
            return consumerRecord.headers();
        });
        return recoverer;
    }

    /**
     * Default error handler with fixed back-off retry.
     *
     * <p>Retries up to 3 times with 1-second intervals before handing the
     * record to the {@link DeadLetterPublishingRecoverer}.
     */
    @Bean
    public DefaultErrorHandler defaultErrorHandler() {
        DefaultErrorHandler handler = new DefaultErrorHandler(
                deadLetterPublishingRecoverer(),
                new FixedBackOff(1000L, 3L));

        // Log each retry attempt for observability
        handler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("Retry attempt {} for record on topic [{}] partition [{}] offset [{}]: {}",
                        deliveryAttempt,
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        ex.getMessage()));

        log.info("DefaultErrorHandler configured [backoff=1000ms, maxRetries=3, dlq={}]", dlqTopic);
        return handler;
    }

    // =========================================================================
    // Admin & Topic Management
    // =========================================================================

    /**
     * KafkaAdmin auto-creates topics listed as {@link NewTopic} beans.
     * In production, topics are managed externally (Terraform / Confluent Cloud),
     * so this primarily serves dev and test environments.
     */
    @Bean
    public KafkaAdmin kafkaAdmin() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        KafkaAdmin admin = new KafkaAdmin(configs);
        admin.setFatalIfBrokerNotAvailable(false); // Don't block startup if broker is down
        return admin;
    }

    /**
     * Outbound notifications topic — consumed by delivery services
     * (email-sender, sms-gateway, push-dispatcher).
     */
    @Bean
    public NewTopic notificationOutboundTopic() {
        return TopicBuilder.name(outboundTopic)
                .partitions(6)
                .replicas(3)
                .config("retention.ms", "604800000")   // 7 days
                .config("cleanup.policy", "delete")
                .build();
    }

    /**
     * Dead letter queue — receives messages that could not be processed
     * after all retries are exhausted. Ops team monitors this topic.
     */
    @Bean
    public NewTopic notificationDlqTopic() {
        return TopicBuilder.name(dlqTopic)
                .partitions(3)
                .replicas(3)
                .config("retention.ms", "2592000000")  // 30 days
                .config("cleanup.policy", "delete")
                .build();
    }
}
