# Apache Kafka to MyKafka Migration Playbook

| Field | Value |
|---|---|
| **Document Number** | MIG-PLB-007 |
| **Version** | 3.1 |
| **Classification** | Internal - Engineering |
| **Approved By** | James Liu, Director of Platform Engineering |
| **Co-Approved By** | Sarah Chen, VP of Engineering |
| **Effective Date** | 2024-07-15 |
| **Last Updated** | 2024-12-03 |
| **Next Review Date** | 2025-03-15 |
| **Owner** | Platform Engineering - Migration Task Force |
| **Distribution** | All Engineering Teams |
| **Related Documents** | CS-MSG-003, SEC-POL-012, INF-STD-005 |
| **JIRA Epic** | MKM-100 (MyKafka Migration Program) |

---

## 1. Executive Summary

This playbook provides step-by-step guidance for migrating existing Apache Kafka-based applications to the MyKafka platform. It is the authoritative reference for all migration activities undertaken as part of the MyKafka Migration Program (MKM).

The MyKafka platform was selected by the Architecture Review Board (ARB-2024-019) as the organization's strategic messaging platform. All existing Kafka applications must be migrated to MyKafka by **Q4 2025** per the timeline established in CS-MSG-003.

This playbook has been developed based on lessons learned from 14 completed migrations during the pilot program (Q1-Q2 2024) and is continuously updated as new patterns and pitfalls are identified.

**Target Audience:** Engineering teams, Tech Leads, and Platform Engineers involved in migration activities.

---

## 2. Pre-Migration Assessment

Before beginning any migration work, the team must complete a Pre-Migration Assessment. This assessment helps identify risks, estimate effort, and prioritize the migration backlog.

### 2.1 Assessment Checklist

Complete the following checklist and file it as a sub-task under your team's MKM JIRA epic:

- [ ] **Inventory all Kafka topics** - List every topic your service produces to or consumes from
- [ ] **Document consumer groups** - List all consumer groups and their current configurations
- [ ] **Identify message schemas** - Catalog all message schemas (Avro, JSON, Protobuf, or unstructured)
- [ ] **Measure throughput** - Record peak and average messages/second for each topic
- [ ] **Measure message sizes** - Record average and P99 message sizes
- [ ] **Identify Kafka Streams usage** - Document any Kafka Streams topologies (requires special migration approach; see Section 8)
- [ ] **Review Kafka Connect usage** - Document any Kafka Connect connectors in use
- [ ] **Catalog configuration** - Export all Kafka producer/consumer configurations
- [ ] **Identify dependencies** - Map which other services produce/consume from your topics
- [ ] **Review security configuration** - Document current SASL/SSL settings
- [ ] **Identify compliance requirements** - Check if any topics carry PII or regulated data (see SEC-POL-012)
- [ ] **Estimate effort** - Use the Migration Effort Calculator (Confluence: MKM/Effort-Calculator)

### 2.2 Migration Complexity Categories

| Category | Criteria | Estimated Effort |
|---|---|---|
| **Simple** | Single producer or consumer, no Kafka Streams, standard configuration | 1-2 sprints |
| **Medium** | Multiple topics, some custom configuration, no Kafka Streams | 2-4 sprints |
| **Complex** | Kafka Streams, Kafka Connect, custom partitioning, high throughput (>10k msg/s) | 4-8 sprints |
| **Critical** | Involves financial/regulated data, ultra-high throughput, or complex exactly-once processing | 6-12 sprints (dedicated migration support) |

### 2.3 Filing the Migration Plan

After completing the assessment, file a Migration Plan in JIRA:

1. Create a new ticket under the MKM epic with type "Migration Plan"
2. Use the template: `MKM-MIGRATION-PLAN-TEMPLATE`
3. Include all findings from the assessment checklist
4. Tag the ticket with your team name and complexity category
5. Assign the ticket to your Tech Lead
6. Notify the Migration Task Force via #mykafka-migration Slack channel

---

## 3. Concept Mapping

Understanding the terminology differences between Apache Kafka and MyKafka is critical for a successful migration. The following table maps Kafka concepts to their MyKafka equivalents:

### 3.1 Core Concepts

| Apache Kafka | MyKafka | Notes |
|---|---|---|
| Topic | **Stream** | Functionally equivalent. Streams use a different naming convention (see CS-MSG-003 Section 3). |
| Partition | **Segment** | MyKafka segments are similar to Kafka partitions but support dynamic rebalancing. Default is 6 (not Kafka's default of 1). |
| Consumer Group | **Reader Group** | Same concept, different name. Reader groups support cooperative rebalancing by default. |
| Broker | **Node** | MyKafka nodes are the equivalent of Kafka brokers. |
| Producer | **Publisher** | The SDK uses "Publisher" but "Producer" is also accepted in code and documentation. |
| Consumer | **Reader** | The SDK uses "Reader" but "Consumer" is also accepted in code and documentation. |
| Record / Message | **Message** | Same concept. MyKafka uses "Message" consistently. |
| Offset | **Position** | MyKafka positions are numerically equivalent to Kafka offsets but use a different internal representation. |
| Zookeeper | *N/A* | MyKafka does not use Zookeeper. Cluster metadata is managed internally (similar to KRaft). |
| Schema Registry | **Schema Registry** | MyKafka has its own schema registry. Avro schemas can be migrated directly. |
| Kafka Streams | **MkStreams** | Requires code rewrite. API is similar but not compatible. See Section 8. |
| Kafka Connect | **MkConnect** | Requires connector reconfiguration. Some Kafka connectors have MkConnect equivalents. |
| Replication Factor | **Replica Count** | Same concept. See INF-STD-005 for required values per environment. |
| ISR (In-Sync Replicas) | **Sync Replicas** | Same concept, different terminology. |
| Log Compaction | **Stream Compaction** | Functionally identical. |
| Consumer Lag | **Reader Lag** | Same concept. Exposed via different metrics endpoints. |

### 3.2 Configuration Concepts

| Apache Kafka | MyKafka | Notes |
|---|---|---|
| `bootstrap.servers` | **`connectionPoints`** | Connection string format differs. See Section 4. |
| `acks` | **`publishAcknowledgement`** | Values: `NONE`, `LEADER`, `ALL` (instead of `0`, `1`, `all`) |
| `group.id` | **`readerGroupId`** | Same concept, configured differently. |
| `auto.offset.reset` | **`initialPosition`** | Values: `EARLIEST`, `LATEST`, `NONE` (instead of `earliest`, `latest`, `none`) |
| `enable.auto.commit` | **`autoAcknowledge`** | Same concept. Default is `false` in MyKafka (vs `true` in Kafka). |
| `max.poll.records` | **`batchSize`** | Same concept. Default is 100 (vs 500 in Kafka). |
| `session.timeout.ms` | **`sessionTimeout`** | Configured as `Duration` object, not milliseconds string. |
| `key.serializer` / `value.serializer` | **`keyCodec`** / **`valueCodec`** | MyKafka uses "Codec" terminology. Built-in codecs: `StringCodec`, `JsonCodec`, `AvroCodec`, `ByteArrayCodec`. |
| `key.deserializer` / `value.deserializer` | (same as above) | MyKafka uses the same codec for serialization and deserialization. |

---

## 4. Configuration Migration Guide

### 4.1 Connection Configuration

**Apache Kafka (old):**

```properties
# application.properties
spring.kafka.bootstrap-servers=kafka-prod-01:9092,kafka-prod-02:9092,kafka-prod-03:9092
spring.kafka.properties.security.protocol=SASL_SSL
spring.kafka.properties.sasl.mechanism=PLAIN
spring.kafka.properties.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="svc-order-service" password="${KAFKA_PASSWORD}";
```

**MyKafka (new):**

```yaml
# application.yml
mykafka:
  connection:
    points: mykafka-prod-01:9100,mykafka-prod-02:9100,mykafka-prod-03:9100
    service-name: order-service
  security:
    protocol: TLS
    tls:
      enabled: true
      mutual-tls: true
      keystore-location: ${KEYSTORE_PATH}
      keystore-password: ${KEYSTORE_PASSWORD}
      truststore-location: ${TRUSTSTORE_PATH}
      truststore-password: ${TRUSTSTORE_PASSWORD}
    auth:
      type: OAUTH2
      client-id: ${MK_CLIENT_ID}
      client-secret: ${MK_CLIENT_SECRET}
      token-endpoint: https://auth.internal/oauth/token
```

**Programmatic (Java) equivalent:**

```java
MkClientConfig config = MkClientConfig.builder()
    .connectionPoints("mykafka-prod-01:9100,mykafka-prod-02:9100,mykafka-prod-03:9100")
    .serviceName("order-service")
    .security(MkSecurityConfig.builder()
        .tls(MkTlsConfig.builder()
            .enabled(true)
            .mutualTls(true)
            .keystorePath(System.getenv("KEYSTORE_PATH"))
            .keystorePassword(System.getenv("KEYSTORE_PASSWORD"))
            .truststorePath(System.getenv("TRUSTSTORE_PATH"))
            .truststorePassword(System.getenv("TRUSTSTORE_PASSWORD"))
            .build())
        .auth(MkAuthConfig.oauth2()
            .clientId(System.getenv("MK_CLIENT_ID"))
            .clientSecret(System.getenv("MK_CLIENT_SECRET"))
            .tokenEndpoint("https://auth.internal/oauth/token")
            .build())
        .build())
    .build();
```

### 4.2 Producer Configuration Migration

**Apache Kafka (old):**

```java
@Configuration
public class KafkaProducerConfig {

    @Bean
    public ProducerFactory<String, OrderEvent> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka-prod-01:9092,kafka-prod-02:9092");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, 3);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 524288); // 512KB
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, OrderEvent> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```

**MyKafka (new):**

```java
@Configuration
public class MyKafkaProducerConfig {

    @Bean
    public MkPublisher<String, OrderEvent> orderEventPublisher(MkClientConfig clientConfig) {
        return MkPublisher.<String, OrderEvent>builder()
            .clientConfig(clientConfig)
            .stream("orders.order.created")
            .keyCodec(MkCodecs.string())
            .valueCodec(MkCodecs.json(OrderEvent.class))
            .publishAcknowledgement(MkAcknowledgement.ALL)
            .idempotent(true)
            .build();
    }
}
```

Or with Spring Boot auto-configuration:

```yaml
mykafka:
  publishers:
    order-events:
      stream: orders.order.created
      key-codec: string
      value-codec: json
      acknowledgement: ALL
      idempotent: true
```

### 4.3 Consumer Configuration Migration

**Apache Kafka (old):**

```java
@Configuration
@EnableKafka
public class KafkaConsumerConfig {

    @Bean
    public ConsumerFactory<String, OrderEvent> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka-prod-01:9092,kafka-prod-02:9092");
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "payment-service-process-orders");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        return new DefaultKafkaConsumerFactory<>(config);
    }

    @KafkaListener(topics = "order-events", groupId = "payment-service-process-orders")
    public void handleOrderEvent(OrderEvent event) {
        paymentService.processOrder(event);
    }
}
```

**MyKafka (new):**

```java
@Configuration
public class MyKafkaConsumerConfig {

    @MkStreamListener(
        stream = "orders.order.created",
        readerGroup = "payment-service-process-orders-group",
        valueCodec = "json:com.company.orders.model.OrderEvent"
    )
    public void handleOrderCreated(MkMessage<OrderEvent> message) {
        log.info("Received order event",
            kv("orderId", message.payload().getOrderId()),
            kv("correlationId", message.headers().correlationId()));
        paymentService.processOrder(message.payload());
    }
}
```

Or with YAML configuration:

```yaml
mykafka:
  readers:
    order-events:
      stream: orders.order.created
      reader-group: payment-service-process-orders-group
      value-codec: json
      initial-position: EARLIEST
      auto-acknowledge: false
      batch-size: 100
      retry:
        max-retries: 3
        initial-backoff: 1s
        max-backoff: 30s
      dead-letter-stream: orders.order.created.dls
```

### 4.4 Topic-to-Stream Name Mapping

When migrating topics, rename them to follow the MyKafka stream naming convention (CS-MSG-003, Section 3):

| Old Kafka Topic | New MyKafka Stream |
|---|---|
| `order-events` | `orders.order.created` |
| `order-updated` | `orders.order.updated` |
| `payment-auth-events` | `payments.payment.authorized` |
| `payment-capture-events` | `payments.payment.captured` |
| `inventory-stock-updates` | `inventory.stock-level.updated` |
| `customer-registered` | `customers.customer.registered` |
| `notification-email-sent` | `notifications.email.sent` |
| `user-activity-events` | `analytics.user-activity.tracked` |

> **Important:** If other teams consume from your Kafka topics, coordinate with them before renaming. The Migration Task Force maintains a cross-team dependency matrix (Confluence: MKM/Dependency-Matrix).

---

## 5. Step-by-Step Migration Process

### Phase 1: Preparation (1-2 weeks)

| Step | Action | Owner | Deliverable |
|---|---|---|---|
| 1.1 | Complete Pre-Migration Assessment (Section 2) | Dev Team | JIRA ticket with assessment |
| 1.2 | Attend MyKafka SDK training session | Dev Team | Training completion certificate |
| 1.3 | Request MyKafka dev environment access | Tech Lead | ServiceNow ticket resolved |
| 1.4 | Request stream creation in dev | Tech Lead | Streams provisioned in dev |
| 1.5 | Set up MyKafka SDK dependencies in project | Dev Team | Build compiles with SDK |
| 1.6 | Request service account for dev | Tech Lead | Service account provisioned |

### Phase 2: Development (2-6 weeks)

| Step | Action | Owner | Deliverable |
|---|---|---|---|
| 2.1 | Implement MyKafka publisher(s) alongside existing Kafka producer(s) | Dev Team | Code in feature branch |
| 2.2 | Implement MyKafka reader(s) alongside existing Kafka consumer(s) | Dev Team | Code in feature branch |
| 2.3 | Migrate message schemas to MyKafka Schema Registry | Dev Team | Schemas registered |
| 2.4 | Implement dead letter stream handling | Dev Team | DLS configured and tested |
| 2.5 | Add required message headers (CS-MSG-003 Section 4) | Dev Team | Headers present in all messages |
| 2.6 | Configure monitoring and alerting (CS-MSG-003 Section 10) | Dev Team | Dashboards and alerts created |
| 2.7 | Update configuration for all environments | Dev Team | Config files updated |
| 2.8 | Write/update unit tests | Dev Team | Tests passing |
| 2.9 | Write/update integration tests | Dev Team | Tests passing |

> **Dual-Write Pattern:** During development, we recommend running both Kafka and MyKafka producers in parallel (dual-write). This allows you to verify message parity before cutting over consumers. See Section 6.3 for details.

### Phase 3: Testing (1-3 weeks)

| Step | Action | Owner | Deliverable |
|---|---|---|---|
| 3.1 | Deploy to dev environment | Dev Team | Running in dev |
| 3.2 | Execute integration test suite in dev | Dev Team | All tests passing |
| 3.3 | Run performance/load tests in dev | Dev Team | Performance baseline established |
| 3.4 | Request staging environment resources | Tech Lead | ServiceNow ticket resolved |
| 3.5 | Deploy to staging | Dev Team | Running in staging |
| 3.6 | Execute integration test suite in staging | Dev Team | All tests passing |
| 3.7 | Run performance/load tests in staging | Dev Team | Performance within 10% of baseline |
| 3.8 | Execute end-to-end tests with dependent services in staging | Dev Team + Partner Teams | E2E tests passing |
| 3.9 | Security review (for Restricted data streams) | Security Team | Security sign-off |

> **MANDATORY:** All integration tests must pass in staging before production deployment is approved. No exceptions. (Reference: MKM-234 - a failed production deployment was traced back to skipped staging tests.)

### Phase 4: Production Cutover (1-2 weeks)

| Step | Action | Owner | Deliverable |
|---|---|---|---|
| 4.1 | Submit Production Migration Request (form: MKM-PROD-CUTOVER) | Tech Lead | JIRA ticket approved |
| 4.2 | Obtain Tech Lead sign-off | Tech Lead | Signed in JIRA |
| 4.3 | Obtain Platform Team sign-off | Migration Task Force | Signed in JIRA |
| 4.4 | Schedule maintenance window (if required) | Tech Lead + SRE | Calendar entry |
| 4.5 | Enable dual-write (Kafka + MyKafka) in production | Dev Team | Both systems receiving messages |
| 4.6 | Verify message parity (compare counts, spot-check content) | Dev Team | Parity confirmed |
| 4.7 | Switch consumers to read from MyKafka | Dev Team | Consumers on MyKafka |
| 4.8 | Monitor for 48 hours | Dev Team + SRE | No issues |
| 4.9 | Disable Kafka producer (stop dual-write) | Dev Team | Only MyKafka active |
| 4.10 | Monitor for 1 week | Dev Team | No issues |
| 4.11 | Decommission Kafka resources | Tech Lead | Kafka topics deleted |
| 4.12 | Update service documentation | Dev Team | README, runbook updated |
| 4.13 | Close migration JIRA ticket | Tech Lead | Ticket resolved |

### Phase 5: Post-Migration Verification (1 week)

| Step | Action | Owner | Deliverable |
|---|---|---|---|
| 5.1 | Verify all monitoring dashboards are functional | Dev Team | Dashboards verified |
| 5.2 | Verify alerting is working | Dev Team | Test alerts received |
| 5.3 | Run post-migration smoke tests | Dev Team | Tests passing |
| 5.4 | Conduct team retrospective | Tech Lead | Retro notes filed in Confluence |
| 5.5 | Update the migration playbook with lessons learned | Tech Lead | This document updated |

---

## 6. Migration Strategies

### 6.1 Big Bang Migration

Switch all producers and consumers from Kafka to MyKafka simultaneously.

- **Pros:** Clean cutover, no dual-write complexity
- **Cons:** High risk, requires coordinated deployment across all services
- **Recommended for:** Simple services with no cross-team dependencies

### 6.2 Strangler Fig Migration

Gradually migrate one topic/consumer at a time.

- **Pros:** Lower risk, can pause if issues arise
- **Cons:** Longer migration period, temporary increase in complexity
- **Recommended for:** Complex services with many topics and multiple consumer teams

### 6.3 Dual-Write Migration (Recommended)

Run Kafka and MyKafka producers in parallel during the transition period.

- **Pros:** Allows verification of message parity, easy rollback
- **Cons:** Temporary duplication of messages, slight performance overhead
- **Recommended for:** Most services; this is the default recommended approach

**Dual-Write Implementation:**

```java
@Service
public class OrderEventPublisher {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final MkPublisher<String, OrderEvent> mkPublisher;

    @Value("${migration.dual-write.enabled:false}")
    private boolean dualWriteEnabled;

    @Value("${migration.primary:kafka}")
    private String primarySystem;

    public void publishOrderCreated(OrderEvent event) {
        if ("mykafka".equals(primarySystem) || dualWriteEnabled) {
            mkPublisher.send(event.getOrderId(), event,
                MkHeaders.builder()
                    .correlationId(MDC.get("traceId"))
                    .originService("order-service")
                    .timestamp(Instant.now())
                    .build());
        }

        if ("kafka".equals(primarySystem) || dualWriteEnabled) {
            kafkaTemplate.send("order-events", event.getOrderId(), event);
        }
    }
}
```

Use feature flags to control the migration:

```yaml
# Phase 1: Kafka primary, MyKafka shadow
migration:
  dual-write:
    enabled: true
  primary: kafka

# Phase 2: MyKafka primary, Kafka shadow
migration:
  dual-write:
    enabled: true
  primary: mykafka

# Phase 3: MyKafka only
migration:
  dual-write:
    enabled: false
  primary: mykafka
```

---

## 7. Common Migration Pitfalls

This section documents known issues encountered during previous migrations. **Read this section carefully before starting your migration.**

### 7.1 Consumer Group Offset Management

**Problem:** When switching from Kafka consumer groups to MyKafka reader groups, message positions (offsets) do not automatically transfer. Consumers may reprocess messages from the beginning of the stream or miss messages.

**Solution:** Use the MyKafka Offset Migration Tool (`mk-offset-migrate`) provided by the Platform Engineering team:

```bash
mk-offset-migrate \
  --kafka-bootstrap kafka-prod-01:9092 \
  --kafka-group payment-service-process-orders \
  --kafka-topic order-events \
  --mk-connection mykafka-prod-01:9100 \
  --mk-reader-group payment-service-process-orders-group \
  --mk-stream orders.order.created
```

> **Reference:** MKM-234 - The Payment Service team experienced duplicate payment processing due to offset reset during migration. This tool was created as a result.

### 7.2 Serialization Differences

**Problem:** Kafka's `JsonSerializer` and MyKafka's `JsonCodec` handle certain edge cases differently, particularly around null values and date/time formatting.

**Solution:**
- Explicitly configure Jackson `ObjectMapper` for both serializers during the dual-write period
- Use ISO-8601 format for all date/time fields
- Test serialization round-trip for all message types

> **Reference:** MKM-567 - The Inventory Service experienced deserialization failures because `LocalDateTime` fields were serialized differently between Kafka's Jackson serializer and MyKafka's default codec. Fixed by explicitly configuring the ObjectMapper.

### 7.3 Partition Count Mismatch

**Problem:** Kafka topics may have a different number of partitions than the MyKafka stream's default segment count. This affects message ordering guarantees and consumer parallelism.

**Solution:**
- Request the same number of segments as the original Kafka partition count, or align with the new standard (6 default, 12 for high-throughput per INF-STD-005)
- If changing partition/segment count, verify that ordering-sensitive consumers are not affected
- Document the change in the migration plan

> **Reference:** MKM-891 - The Analytics team changed from 24 Kafka partitions to 6 MyKafka segments without realizing their consumers depended on per-partition ordering. Had to increase to 24 segments to maintain ordering guarantees.

### 7.4 Header Format Incompatibilities

**Problem:** Kafka headers are byte arrays. MyKafka headers are typed strings. Direct migration of binary headers will fail.

**Solution:**
- Convert all binary headers to string representations before migration
- Ensure all headers comply with CS-MSG-003 Section 4 (required headers)
- Remove any Kafka-internal headers (those prefixed with `__kafka`)

### 7.5 Exactly-Once Semantics Differences

**Problem:** Kafka's exactly-once semantics (EOS) via transactions have a different API in MyKafka. Direct port of transactional Kafka code will not compile.

**Solution:**
- Rewrite transactional code using MyKafka's `MkTransaction` API
- Test thoroughly; the semantics are equivalent but the failure modes differ
- See the MyKafka SDK documentation for transaction examples

> **Reference:** MKM-1023 - The Billing Service migration was delayed 3 weeks due to exactly-once semantics differences. The team recommends budgeting extra time for services using Kafka transactions.

### 7.6 Connection String Format

**Problem:** Kafka uses `host:port` pairs separated by commas. MyKafka uses the same format but with different default ports (9100 vs 9092). Copy-pasting connection strings will result in connection failures.

**Solution:**
- Use environment-specific configuration (see INF-STD-005 for cluster addresses)
- Never hardcode connection strings; use environment variables or config maps
- Verify connectivity with `mk-health-check` tool before deploying

### 7.7 Auto-Commit Default Change

**Problem:** Kafka defaults to `enable.auto.commit=true`. MyKafka defaults to `autoAcknowledge=false`. This can cause messages to be re-delivered unexpectedly if you don't explicitly acknowledge them.

**Solution:**
- Always explicitly configure `autoAcknowledge` in your consumer config
- If your existing Kafka consumer relies on auto-commit, set `autoAcknowledge: true` in MyKafka
- Better yet, migrate to manual acknowledgment for more control

> **Reference:** MKM-1156 - Three services experienced message redelivery storms after migration because they relied on Kafka's auto-commit default. All three required hotfixes.

### 7.8 Metric Name Changes

**Problem:** Kafka metrics (exposed via JMX or Micrometer) have different names than MyKafka metrics. Existing dashboards and alerts will break after migration.

**Solution:**
- Update Grafana dashboards to use MyKafka metric names (see CS-MSG-003 Section 10)
- Update alert rules
- During dual-write, you can have both Kafka and MyKafka metrics side-by-side for comparison

---

## 8. Kafka Streams Migration

Migrating Kafka Streams applications to MyKafka's MkStreams requires special attention as the API is similar but not drop-in compatible.

### 8.1 Key Differences

| Feature | Kafka Streams | MkStreams |
|---|---|---|
| Topology builder | `StreamsBuilder` | `MkStreamTopology.builder()` |
| KStream | `KStream<K, V>` | `MkStream<K, V>` |
| KTable | `KTable<K, V>` | `MkTable<K, V>` |
| State stores | RocksDB-backed | RocksDB or Redis-backed |
| Windowing | Time-based, session | Time-based, session, count-based |
| Punctuator | `Punctuator` interface | `MkScheduledAction` |

### 8.2 Migration Approach

1. Map the existing Kafka Streams topology to MkStreams equivalents
2. Rewrite the topology using MkStreams builder API
3. Migrate state stores (if stateful processing is used)
4. Test with the same input data to verify equivalent output
5. Deploy using the dual-write pattern for verification

> **Important:** Kafka Streams state stores cannot be directly migrated. For stateful applications, plan for a state rebuild period after migration.

### 8.3 Example Topology Migration

**Kafka Streams (old):**

```java
StreamsBuilder builder = new StreamsBuilder();
KStream<String, OrderEvent> orders = builder.stream("order-events");

orders
    .filter((key, value) -> value.getStatus().equals("COMPLETED"))
    .mapValues(event -> new OrderCompletedSummary(event))
    .to("order-completed-summaries");
```

**MkStreams (new):**

```java
MkStreamTopology topology = MkStreamTopology.builder()
    .source("orders.order.created", MkCodecs.string(), MkCodecs.json(OrderEvent.class))
    .filter((key, value) -> value.getStatus().equals("COMPLETED"))
    .mapValues(event -> new OrderCompletedSummary(event))
    .sink("orders.order-summary.completed", MkCodecs.string(), MkCodecs.json(OrderCompletedSummary.class))
    .build();
```

---

## 9. Testing Requirements

### 9.1 Unit Testing

All migrated code must have unit tests that verify:

- Message serialization/deserialization
- Header construction
- Business logic behavior with MyKafka message wrappers
- Error handling and DLS routing

Use the `mykafka-test-support` library:

```java
@MkTest
class OrderEventPublisherTest {

    @MkMockPublisher
    private MkPublisher<String, OrderEvent> publisher;

    @Test
    void should_PublishOrderCreatedEvent() {
        OrderEvent event = new OrderEvent("ORD-123", "CREATED");

        orderEventPublisher.publishOrderCreated(event);

        MkPublisherAssertions.assertThat(publisher)
            .hasSentMessage()
            .toStream("orders.order.created")
            .withKey("ORD-123")
            .withHeader("mk-origin-service", "order-service")
            .withPayloadMatching(e -> e.getOrderId().equals("ORD-123"));
    }
}
```

### 9.2 Integration Testing

Integration tests must use the MyKafka Test Container:

```java
@SpringBootTest
@MkTestContainer
class OrderServiceIntegrationTest {

    @MkTestStream("orders.order.created")
    private MkTestStreamHelper<String, OrderEvent> orderStream;

    @Test
    void should_ProcessOrderAndPublishPaymentEvent() {
        OrderEvent event = new OrderEvent("ORD-456", "CREATED");

        orderStream.send("ORD-456", event);

        MkTestStreamHelper<String, PaymentEvent> paymentStream =
            mkTestContainer.stream("payments.payment.authorized");

        paymentStream.awaitMessage(Duration.ofSeconds(10))
            .assertPayload(p -> p.getOrderId().equals("ORD-456"));
    }
}
```

### 9.3 Performance Testing

Before production deployment, run performance tests that verify:

- Throughput matches or exceeds the existing Kafka implementation
- Latency is within acceptable bounds (P99 < 100ms for standard streams)
- Consumer lag remains stable under expected load
- No message loss under failure conditions

Use the `mk-perf-test` tool for standardized performance benchmarks:

```bash
mk-perf-test \
  --connection mykafka-stg-01:9100 \
  --stream orders.order.created \
  --message-size 1024 \
  --messages 1000000 \
  --producers 4 \
  --consumers 4 \
  --report-file perf-results.json
```

### 9.4 Mandatory Test Gate

**All integration tests must pass in the staging environment before production deployment is permitted.** This is enforced via the CI/CD pipeline. The deployment gate requires:

1. All unit tests passing (minimum 80% coverage)
2. All integration tests passing in staging
3. Performance test results within acceptable bounds
4. No critical or high-severity SonarQube findings

---

## 10. Rollback Plan

Every migration must have a documented rollback plan. Use the following template:

### 10.1 Rollback Plan Template

```
ROLLBACK PLAN - [Service Name] MyKafka Migration
=================================================

Service:        [service-name]
Migration Date: [YYYY-MM-DD]
Tech Lead:      [name]
Rollback Owner: [name]

TRIGGER CONDITIONS:
- [ ] Message loss detected (> 0 messages)
- [ ] Processing latency exceeds [X]ms P99 for [Y] minutes
- [ ] Consumer lag exceeds [X] messages for [Y] minutes
- [ ] Error rate exceeds [X]% for [Y] minutes
- [ ] Other: [describe]

ROLLBACK STEPS:
1. Notify #mykafka-migration and #platform-oncall Slack channels
2. Set feature flag: migration.primary=kafka
3. Set feature flag: migration.dual-write.enabled=true (if not already)
4. Verify Kafka consumers are processing messages
5. Monitor for 30 minutes
6. If stable, set migration.dual-write.enabled=false
7. File post-mortem JIRA ticket under MKM epic

ROLLBACK TIME ESTIMATE: [X] minutes

DATA RECONCILIATION:
- Messages produced only to MyKafka during the incident window must be
  replayed to Kafka using: mk-export --stream [stream-name] --from [timestamp] --to [timestamp] | kafka-console-producer --topic [topic-name]
- Verify message counts match between systems

COMMUNICATION:
- Notify dependent teams: [list teams]
- Update #mykafka-migration Slack channel
- File incident report within 24 hours
```

### 10.2 Rollback Testing

We **strongly recommend** testing your rollback plan in the staging environment before the production cutover. At minimum, practice the feature flag switches and verify that consumers reconnect to Kafka successfully.

> **Reference:** MKM-789 - The Notification Service team discovered during a production rollback that their Kafka consumer group offsets had expired (7-day retention). They lost 3 days of offset data and had to manually set offsets. **Always verify offset retention settings before migration.**

---

## 11. Sign-Off Requirements

Production migration cutover requires the following sign-offs:

| Approver | Role | What They Verify |
|---|---|---|
| **Tech Lead** | Development team lead | Code quality, tests passing, rollback plan exists |
| **Platform Engineering** | Migration Task Force member | MyKafka configuration correct, resource provisioning complete |
| **QA Lead** (if applicable) | Quality Assurance | Test coverage adequate, staging tests passed |
| **Security** (if Restricted data) | Information Security Office | SEC-POL-012 compliance verified |
| **SRE** (for high-throughput services) | Site Reliability Engineering | Monitoring, alerting, runbook updated |

Sign-offs are recorded in the JIRA migration ticket. Use the `MKM-SIGNOFF` custom field.

### 11.1 Emergency Migration

In the event that a migration must be expedited (e.g., due to a Kafka security vulnerability or infrastructure issue), the following reduced sign-off is acceptable:

1. Tech Lead sign-off
2. Platform Engineering sign-off
3. Verbal approval from VP of Engineering (documented in JIRA within 24 hours)

Emergency migrations must still have a rollback plan.

---

## 12. Resource Request Process

### 12.1 Stream Provisioning

Request new MyKafka streams via the Stream Registry portal (https://stream-registry.internal):

1. Log in with your corporate SSO
2. Navigate to "Request New Stream"
3. Fill in the required fields (name, schema, classification, throughput estimate)
4. Submit for approval
5. Streams are typically provisioned within 2 business days for dev/staging, 5 business days for production

### 12.2 Cluster Resources

For resource provisioning beyond default allocations (e.g., additional segments, custom retention), submit a ServiceNow ticket:

- **Category:** Platform Engineering
- **Sub-category:** MyKafka Resource Request
- **Template:** `MK-RESOURCE-REQUEST`

### 12.3 Support

| Channel | Purpose | Response Time |
|---|---|---|
| #mykafka-migration | Migration questions and coordination | Business hours |
| #messaging-platform | General MyKafka questions | Business hours |
| #platform-oncall | Urgent production issues | 24/7 (15-minute response) |
| mykafka-support@company.internal | Email support | 1 business day |
| Migration Task Force office hours | Live help (Tuesdays 2-4pm) | N/A |

---

## Appendix A: Lessons Learned from Previous Migrations

This appendix captures lessons learned from completed migrations. It is updated regularly. Teams are encouraged to contribute their own findings after completing their migration.

### A.1 Payment Service Migration (MKM-234)

**Team:** Payments Team
**Complexity:** Critical
**Duration:** 8 weeks (originally estimated 4 weeks)

**What went well:**
- Dual-write pattern caught a serialization bug before it affected production
- Thorough performance testing identified a throughput regression early

**What went wrong:**
- Consumer group offsets were not migrated, causing duplicate payment processing in staging
- Staging tests were skipped under time pressure, leading to a production issue
- The team underestimated the effort to migrate custom Kafka interceptors

**Action items:**
- Created the `mk-offset-migrate` tool (now standard practice)
- Enforced mandatory staging tests in CI/CD pipeline
- Added interceptor migration guidance to this playbook (Section 7)

---

### A.2 Inventory Service Migration (MKM-567)

**Team:** Inventory & Fulfillment
**Complexity:** Medium
**Duration:** 3 weeks

**What went well:**
- Clean migration with minimal issues
- Good communication with dependent teams (Warehouse, Shipping)

**What went wrong:**
- `LocalDateTime` serialization incompatibility between Kafka and MyKafka codecs
- Team spent 2 days debugging before identifying the issue

**Action items:**
- Documented serialization pitfall in Section 7.2
- Added serialization round-trip test recommendation to testing requirements

---

### A.3 Analytics Platform Migration (MKM-891)

**Team:** Data Engineering
**Complexity:** Complex
**Duration:** 6 weeks

**What went well:**
- MkStreams migration was smoother than expected for simple topologies
- Performance was 20% better than the original Kafka Streams implementation

**What went wrong:**
- Changed from 24 partitions to 6 segments, breaking per-partition ordering guarantees
- Had to reconfigure to 24 segments post-deployment
- State store migration required a full rebuild (3 hours of downtime)

**Action items:**
- Added partition count guidance to Section 7.3
- Added state store migration warning to Section 8

---

### A.4 Notification Service Migration (MKM-789)

**Team:** Customer Communications
**Complexity:** Medium
**Duration:** 4 weeks

**What went well:**
- First team to successfully use the dual-write pattern in production
- Documented the pattern, which became the recommended approach

**What went wrong:**
- During rollback testing, discovered Kafka consumer group offsets had expired
- Rollback required manual offset reset, adding 2 hours to the incident
- Some email notifications were sent twice during the transition

**Action items:**
- Added offset retention warning to Section 10.2
- Updated rollback plan template to include offset verification step

---

### A.5 Billing Service Migration (MKM-1023)

**Team:** Billing & Revenue
**Complexity:** Critical
**Duration:** 10 weeks (originally estimated 6 weeks)

**What went well:**
- Security review was thorough and identified a potential PII exposure in headers
- Successfully migrated exactly-once processing (first team to do so)

**What went wrong:**
- Exactly-once semantics migration took 3 weeks longer than estimated
- MyKafka transaction API behaves differently under network partitions
- Insufficient documentation on MkStreams transactional support at the time

**Action items:**
- Contributed MkStreams transaction documentation to the SDK team
- Added exactly-once migration guidance to Section 7.5
- Recommended extra time budget for transactional services

---

### A.6 Order Service Migration (MKM-1156)

**Team:** Orders & Checkout
**Complexity:** Complex
**Duration:** 5 weeks

**What went well:**
- Comprehensive integration test suite caught most issues before staging
- Good use of feature flags for gradual rollout

**What went wrong:**
- Three consumer services experienced message redelivery storms due to auto-commit default change
- Message size limit confusion: team configured for 512KB (old Kafka limit) but MyKafka cluster was set to 256KB, causing rejected messages
- Took 4 hours to diagnose the size limit issue

**Action items:**
- Added auto-commit pitfall to Section 7.7
- Clarified message size limits in CS-MSG-003 Section 8
- Recommended explicit configuration of all defaults (don't rely on implicit behavior)

---

## Appendix B: Quick Reference Card

### Connection Points by Environment

| Environment | Connection Points |
|---|---|
| Dev | `mykafka-dev-01:9100` |
| Staging | `mykafka-stg-01:9100,mykafka-stg-02:9100` |
| Production | `mykafka-prod-01:9100,mykafka-prod-02:9100,mykafka-prod-03:9100` |

### SDK Dependencies

```kotlin
implementation("com.company.mykafka:mykafka-client-java:2.4.1")
implementation("com.company.mykafka:mykafka-spring-boot-starter:2.4.1")
testImplementation("com.company.mykafka:mykafka-test-support:2.4.1")
```

### Key Slack Channels

| Channel | Purpose |
|---|---|
| #mykafka-migration | Migration coordination |
| #messaging-platform | General MyKafka support |
| #platform-oncall | Urgent production issues |
| #engineering-standards | Standards questions |

### Key JIRA References

| Ticket | Description |
|---|---|
| MKM-100 | MyKafka Migration Program epic |
| MKM-234 | Payment Service migration (offsets lesson) |
| MKM-567 | Inventory Service migration (serialization lesson) |
| MKM-789 | Notification Service migration (rollback lesson) |
| MKM-891 | Analytics Platform migration (partition lesson) |
| MKM-1023 | Billing Service migration (EOS lesson) |
| MKM-1156 | Order Service migration (auto-commit lesson) |

---

## Revision History

| Version | Date | Author | Changes |
|---|---|---|---|
| 3.1 | 2024-12-03 | Migration Task Force | Added Order Service lessons learned (MKM-1156); updated SDK version to 2.4.1 |
| 3.0 | 2024-10-15 | Migration Task Force | Added Kafka Streams migration section; expanded testing requirements |
| 2.1 | 2024-09-01 | James Liu | Added Billing Service lessons learned (MKM-1023) |
| 2.0 | 2024-07-15 | Migration Task Force | Major rewrite incorporating pilot program lessons learned |
| 1.1 | 2024-05-01 | Migration Task Force | Updated rollback plan template based on Notification Service incident |
| 1.0 | 2024-03-01 | James Liu | Initial publication for pilot program |

---

*This playbook is a living document. If you encounter issues not covered here, please contribute your findings by submitting a PR to the standards repository or contacting the Migration Task Force at mig-taskforce@company.internal.*

*For urgent migration issues, contact #platform-oncall on Slack.*
