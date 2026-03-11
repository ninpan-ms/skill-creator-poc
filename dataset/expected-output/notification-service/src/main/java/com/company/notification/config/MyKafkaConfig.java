package com.company.notification.config;

import com.internal.mykafka.admin.StreamAdminClient;
import com.internal.mykafka.admin.StreamDefinition;
import com.internal.mykafka.config.StreamConfig;
import com.internal.mykafka.auth.TokenProvider;
import com.internal.mykafka.schema.SchemaValidationConfig;
import com.internal.mykafka.spring.MyKafkaProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import jakarta.annotation.PostConstruct;
import java.time.Duration;

/**
 * MyKafka Configuration for the Notification Service.
 *
 * Migrated from Kafka: KafkaConfig.java → MyKafkaConfig.java
 *
 * Key changes from the original Kafka configuration:
 * - Removed @EnableKafka: MyKafka uses auto-configuration, no explicit enable needed.
 * - Removed all ProducerFactory/ConsumerFactory/KafkaListenerContainerFactory beans:
 *   these are auto-configured by mykafka-spring-boot-starter from application.yml properties.
 * - Removed all Map-based property configuration (ProducerConfig, ConsumerConfig):
 *   MyKafka uses typed builder pattern and YAML-based auto-configuration instead.
 * - Added stream creation via StreamAdminClient and StreamDefinition (replaces KafkaAdmin/NewTopic).
 * - Added SchemaValidationConfig bean for mandatory schema validation (CS-MSG-003, Section 5).
 * - Added dead letter stream configuration per company standard (CS-MSG-003, Section 7).
 *
 * Most configuration now comes from application.yml under the "mykafka" prefix.
 * See MyKafkaProperties for the full mapping from spring.kafka.* to mykafka.*.
 */
@Configuration
public class MyKafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(MyKafkaConfig.class);

    // Migrated from Kafka: stream names follow {domain}.{entity}.{event-type} convention (CS-MSG-003, Section 3)
    public static final String STREAM_USER_REGISTERED = "users.user.registered";
    public static final String STREAM_ORDER_STATUS_CHANGED = "orders.order.status-changed";
    public static final String STREAM_PAYMENT_COMPLETED = "payments.payment.completed";
    public static final String STREAM_NOTIFICATION_OUTBOUND = "notification.notification.outbound";
    public static final String STREAM_NOTIFICATION_DEAD_LETTER = "notification.notification.dead-letter";

    @Autowired
    private MyKafkaProperties myKafkaProperties;

    /**
     * Schema validation configuration bean.
     *
     * Migrated from Kafka: Kafka used a separate Schema Registry client (Confluent).
     * MyKafka has built-in schema validation configured via SchemaValidationConfig.
     * Schema validation is MANDATORY for production streams (CS-MSG-003, Section 5).
     */
    @Bean
    public SchemaValidationConfig schemaValidationConfig() {
        return SchemaValidationConfig.fromRegistry(
                myKafkaProperties.getSchema().getRegistryUrl(),
                myKafkaProperties.getSchema().isStrictMode()
        );
    }

    /**
     * Initialize streams on application startup.
     *
     * Migrated from Kafka: previously used KafkaAdmin with NewTopic beans.
     * Now uses StreamAdminClient with StreamDefinition (builder pattern).
     *
     * Note: In production, streams are typically pre-provisioned via the Stream Registry
     * portal (INF-STD-005, Section 3). This programmatic creation is primarily for
     * dev/test environments.
     */
    @PostConstruct
    public void createStreams() {
        log.info("Initializing MyKafka streams for notification-service");

        StreamConfig streamConfig = StreamConfig.builder()
                .clusterNodes(myKafkaProperties.getClusterNodes())
                .tokenProvider(TokenProvider.fromServiceAccount(
                        myKafkaProperties.getAuth().getServiceAccountName(),
                        myKafkaProperties.getAuth().getAuthServiceUrl()))
                .enableTls(myKafkaProperties.getTls().isEnabled())
                .tlsCertPath(myKafkaProperties.getTls().getCertPath())
                .build();

        try (StreamAdminClient adminClient = new StreamAdminClient(streamConfig)) {

            // Migrated from Kafka: NewTopic("notification-outbound", 6, (short) 3)
            // → StreamDefinition with builder pattern
            adminClient.createStream(STREAM_NOTIFICATION_OUTBOUND,
                    StreamDefinition.builder()
                            .partitions(6)
                            .replicationFactor(3)
                            .retentionPeriod(Duration.ofDays(14))
                            .maxMessageSizeBytes(524288) // 512KB per INF-STD-005, Section 4.5
                            .build());

            // Migrated from Kafka: dead letter topic was configured via DeadLetterPublishingRecoverer.
            // MyKafka uses explicit dead letter stream creation (CS-MSG-003, Section 7).
            adminClient.createStream(STREAM_NOTIFICATION_DEAD_LETTER,
                    StreamDefinition.builder()
                            .partitions(6)
                            .replicationFactor(3)
                            .retentionPeriod(Duration.ofDays(30)) // longer retention for DLS
                            .maxMessageSizeBytes(524288)
                            .build());

            log.info("MyKafka streams initialized successfully");
        } catch (Exception e) {
            log.warn("Stream creation failed (streams may already exist): {}", e.getMessage());
        }
    }
}
