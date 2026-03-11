# Messaging and Event Streaming Coding Standards

| Field | Value |
|---|---|
| **Document Number** | CS-MSG-003 |
| **Version** | 2.0 |
| **Classification** | Internal - Engineering |
| **Approved By** | James Liu, Director of Platform Engineering |
| **Effective Date** | 2024-06-01 |
| **Last Reviewed** | 2024-11-15 |
| **Next Review Date** | 2025-06-01 |
| **Owner** | Platform Engineering - Messaging Team |
| **Distribution** | All Engineering Teams |
| **Supersedes** | CS-MSG-002 (Kafka Messaging Standards, retired) |
| **Related Documents** | CS-GEN-001, SEC-POL-012, MIG-PLB-007, INF-STD-005 |

---

## 1. Purpose and Scope

This document defines mandatory coding standards for all messaging and event streaming implementations across the organization. It applies to all teams building producers, consumers, or stream processing applications.

**This document supersedes CS-MSG-002 (Kafka Messaging Standards).** All references to the previous Kafka standards document should be considered obsolete. Teams still operating under CS-MSG-002 should contact the Messaging Team (#messaging-platform on Slack) for migration guidance.

> **IMPORTANT POLICY CHANGE (Effective 2024-06-01):**
> All new messaging implementations **MUST** use the **MyKafka** platform. Apache Kafka is deprecated for new projects effective immediately. See Section 2 for details.

---

## 2. Platform Requirements

### 2.1 MyKafka Mandate

Effective June 1, 2024, **MyKafka** is the sole approved messaging platform for new development. This decision was ratified by the Architecture Review Board (ARB-2024-019) following a successful 6-month pilot program.

| Category | Requirement |
|---|---|
| **New Projects** | Must use MyKafka. No exceptions. |
| **Existing Kafka Projects** | Must migrate to MyKafka by **Q4 2025** (December 31, 2025). |
| **Kafka Client Libraries** | Deprecated. Do not upgrade to new versions. |
| **MyKafka SDK** | Use `mykafka-client-java` version 2.x or later (see Artifactory). |

### 2.2 Migration Timeline

All teams with existing Apache Kafka implementations must adhere to the following migration timeline:

| Milestone | Date | Requirement |
|---|---|---|
| Migration Plan Submitted | 2024-09-30 | Filed in JIRA under MKM epic |
| Dev Environment Migration | 2025-03-31 | Running on MyKafka in dev |
| Staging Environment Migration | 2025-06-30 | Running on MyKafka in staging |
| Production Migration Complete | 2025-12-31 | Full production cutover |

Teams that cannot meet these deadlines must file an exception request (see Section 11).

### 2.3 MyKafka SDK Dependencies

Add the following to your `build.gradle.kts`:

```kotlin
dependencies {
    implementation("com.company.mykafka:mykafka-client-java:2.4.1")
    implementation("com.company.mykafka:mykafka-spring-boot-starter:2.4.1")

    // For schema validation
    implementation("com.company.mykafka:mykafka-schema-registry-client:2.4.1")

    // For testing
    testImplementation("com.company.mykafka:mykafka-test-support:2.4.1")
}
```

For Maven users:

```xml
<dependency>
    <groupId>com.company.mykafka</groupId>
    <artifactId>mykafka-client-java</artifactId>
    <version>2.4.1</version>
</dependency>
```

---

## 3. Stream Naming Conventions

### 3.1 Stream Name Format

All MyKafka streams must follow this naming convention:

```
{domain}.{entity}.{event-type}
```

| Component | Description | Rules |
|---|---|---|
| `domain` | Business domain | Lowercase, singular. Must be from the approved domain registry. |
| `entity` | The entity the event relates to | Lowercase, singular, hyphenated if multi-word. |
| `event-type` | The type of event | Lowercase, past tense verb or state. |

**Examples:**

```
orders.order.created
orders.order.updated
orders.order.cancelled
payments.payment.authorized
payments.payment.captured
payments.refund.initiated
inventory.stock-level.updated
customers.customer.registered
customers.customer-profile.updated
notifications.email.sent
notifications.email.bounced
```

### 3.2 Reserved Prefixes

The following stream name prefixes are reserved and must not be used by application teams:

- `platform.*` - Platform Engineering internal streams
- `_mykafka.*` - MyKafka system streams
- `audit.*` - Compliance and audit streams (managed by Security team)
- `test.*` - Test streams (dev and staging environments only)

### 3.3 Stream Registration

All production streams must be registered in the **Stream Registry** (available at https://stream-registry.internal). Registration requires:

- Stream name (following Section 3.1 conventions)
- Owning team
- Schema (Avro or JSON Schema)
- Data classification (Public, Internal, Confidential, Restricted)
- Expected throughput (messages/second)
- Retention requirements

---

## 4. Required Message Headers

### 4.1 Mandatory Headers

All messages published to MyKafka streams **MUST** include the following headers:

| Header | Type | Description | Example |
|---|---|---|---|
| `mk-correlation-id` | String (UUID) | Unique identifier for tracing a request across services | `550e8400-e29b-41d4-a716-446655440000` |
| `mk-origin-service` | String | Name of the service that produced the message | `order-service` |
| `mk-timestamp` | String (ISO-8601) | Timestamp when the message was created | `2024-06-15T10:30:00.000Z` |

### 4.2 Recommended Headers

The following headers are recommended but not mandatory:

| Header | Type | Description |
|---|---|---|
| `mk-message-type` | String | Fully qualified class name or schema identifier |
| `mk-schema-version` | Integer | Version of the message schema |
| `mk-source-event-id` | String | ID of the originating event (for event chains) |
| `mk-retry-count` | Integer | Number of times this message has been retried |

### 4.3 Header Implementation

Use the MyKafka SDK's `MkHeaders` builder:

```java
MkHeaders headers = MkHeaders.builder()
    .correlationId(UUID.randomUUID().toString())
    .originService("order-service")
    .timestamp(Instant.now())
    .customHeader("mk-schema-version", "3")
    .build();
```

> **SECURITY NOTE:** PII data (names, email addresses, account numbers, etc.) must **NEVER** be placed in message headers. Headers are logged in plaintext by the platform's monitoring systems. See SEC-POL-012, Section 4.

---

## 5. Schema Validation

### 5.1 Production Schema Requirement

All streams deployed to **staging** and **production** environments **MUST** have a registered schema. The schema must be registered in the MyKafka Schema Registry before any messages are published.

Supported schema formats:
- **Avro** (preferred for high-throughput streams)
- **JSON Schema** (acceptable for lower-throughput or human-readable requirements)

Protobuf support is on the roadmap (expected Q2 2025) but is not currently supported.

### 5.2 Schema Evolution Rules

Schemas must follow **backward-compatible** evolution by default. This means:

- New fields must have default values
- Fields must not be removed (deprecate instead)
- Field types must not change
- Enum values must not be removed

To request a different compatibility mode (forward, full, none), submit a request to the Messaging Team with justification.

### 5.3 Schema Registration

```java
// Register schema programmatically
MkSchemaRegistryClient schemaClient = MkSchemaRegistryClient.builder()
    .registryUrl("https://schema-registry.internal")
    .build();

schemaClient.register("orders.order.created", orderCreatedSchema);
```

---

## 6. Reader Group Naming

### 6.1 Reader Group Convention

All MyKafka reader groups must follow this naming pattern:

```
{service-name}-{function}-group
```

| Component | Description | Example |
|---|---|---|
| `service-name` | The consuming service's name | `payment-service` |
| `function` | Brief description of the consumer's purpose | `process-orders` |

**Examples:**

```
payment-service-process-orders-group
notification-service-send-emails-group
inventory-service-update-stock-group
analytics-service-ingest-events-group
```

### 6.2 Reader Group Rules

- Each logical consumer function must have its own reader group.
- Do not share reader groups across different services.
- Do not reuse reader group names from decommissioned consumers (offset data may persist and cause unexpected behavior).

---

## 7. Error Handling and Dead Letter Streams

### 7.1 Dead Letter Stream Pattern (Mandatory)

All consumer applications **MUST** implement the dead letter stream (DLS) pattern. Messages that fail processing after the configured retry attempts must be routed to a dead letter stream.

Dead letter stream naming convention:

```
{original-stream-name}.dls
```

Example: `orders.order.created.dls`

### 7.2 Retry Policy

The standard retry configuration is:

| Parameter | Default | Notes |
|---|---|---|
| Max retries | 3 | Before routing to DLS |
| Initial backoff | 1 second | |
| Max backoff | 30 seconds | |
| Backoff multiplier | 2.0 | Exponential backoff |

```java
MkConsumerConfig config = MkConsumerConfig.builder()
    .readerGroup("payment-service-process-orders-group")
    .stream("orders.order.created")
    .retryPolicy(MkRetryPolicy.builder()
        .maxRetries(3)
        .initialBackoff(Duration.ofSeconds(1))
        .maxBackoff(Duration.ofSeconds(30))
        .backoffMultiplier(2.0)
        .build())
    .deadLetterStream("orders.order.created.dls")
    .build();
```

### 7.3 DLS Monitoring

All dead letter streams must have alerting configured. A message landing in a DLS must trigger a notification to the owning team's Slack channel within 5 minutes. Use the standard alerting template in Grafana (template ID: `mykafka-dls-alert`).

### 7.4 DLS Reprocessing

The Messaging Team provides a reprocessing tool (`mk-dls-replay`) for replaying messages from dead letter streams. Contact #messaging-platform for access.

---

## 8. Message Size Limits

### 8.1 Maximum Message Size

The maximum permitted message size is **256KB** per message. This is enforced at the platform level.

> **Note:** While the default MyKafka configuration supports up to 1MB messages, our infrastructure is configured with a 256KB limit to ensure optimal cluster performance and reduce the risk of broker memory pressure. Messages exceeding 256KB will be rejected by the broker.

*[Editor's note: The Platform Engineering team has approved an increase to 512KB effective Q1 2025. This document will be updated at the next review cycle. In the interim, teams may request the 512KB limit for specific streams via a ServiceNow ticket to Platform Engineering.]*

### 8.2 Large Message Handling

For payloads exceeding the size limit:

1. **Claim Check Pattern** - Store the large payload in S3/MinIO and send a reference (URI) in the message.
2. **Message Splitting** - Split large payloads into multiple smaller messages with sequence metadata.

The Claim Check pattern is preferred. The MyKafka SDK provides built-in support:

```java
MkClaimCheckProducer producer = MkClaimCheckProducer.builder()
    .stream("orders.order-document.created")
    .objectStore(s3ObjectStore)
    .sizeThreshold(DataSize.kilobytes(200))
    .build();
```

---

## 9. Idempotency Requirements

### 9.1 Producer Idempotency

All producers **MUST** enable idempotent publishing to prevent duplicate messages during retries:

```java
MkProducerConfig config = MkProducerConfig.builder()
    .stream("orders.order.created")
    .idempotent(true)  // This is actually the default in SDK 2.x
    .build();
```

> As of MyKafka SDK 2.0, idempotent publishing is enabled by default. Explicitly disabling it requires Architecture Review Board approval.

### 9.2 Consumer Idempotency

Consumers **MUST** be designed to handle duplicate messages safely. Strategies include:

1. **Idempotency Key** - Use the `mk-correlation-id` header or a business-level unique key to detect and skip duplicate processing.
2. **Database Constraints** - Use unique constraints or upsert operations to prevent duplicate side effects.
3. **Idempotency Store** - Maintain a record of processed message IDs (with TTL-based expiry).

```java
@MkStreamListener(stream = "orders.order.created",
                   readerGroup = "payment-service-process-orders-group")
public void handleOrderCreated(MkMessage<OrderCreated> message) {
    String idempotencyKey = message.headers().correlationId();

    if (processedMessageStore.exists(idempotencyKey)) {
        log.info("Duplicate message detected, skipping",
            kv("correlationId", idempotencyKey));
        return;
    }

    // Process the message
    paymentService.authorizePayment(message.payload());

    processedMessageStore.markProcessed(idempotencyKey, Duration.ofHours(24));
}
```

### 9.3 Exactly-Once Processing

For scenarios requiring exactly-once semantics, use MyKafka transactions:

```java
mkTemplate.executeInTransaction(operations -> {
    OrderCreated event = operations.receive("orders.order.created");
    PaymentAuthorized result = processPayment(event);
    operations.send("payments.payment.authorized", result);
});
```

> **Warning:** Transactional processing has a performance overhead of approximately 15-20%. Use only when business requirements demand exactly-once semantics.

---

## 10. Monitoring and Observability

### 10.1 Required Metrics

All MyKafka applications must expose the following metrics (auto-configured when using `mykafka-spring-boot-starter`):

**Producer Metrics:**
- `mykafka.producer.messages.sent.total` - Total messages sent
- `mykafka.producer.messages.failed.total` - Total failed sends
- `mykafka.producer.message.size.bytes` - Message size histogram
- `mykafka.producer.send.latency.ms` - Send latency histogram

**Consumer Metrics:**
- `mykafka.consumer.messages.received.total` - Total messages received
- `mykafka.consumer.messages.processed.total` - Total messages processed
- `mykafka.consumer.processing.latency.ms` - Processing latency histogram
- `mykafka.consumer.lag` - Consumer lag (messages behind)
- `mykafka.consumer.dls.messages.total` - Messages sent to DLS

### 10.2 Dashboards

Use the standard Grafana dashboard template: `MyKafka Service Dashboard` (ID: `mykafka-svc-001`). Clone the template and customize for your service. Do not modify the shared template.

### 10.3 Alerting

Minimum required alerts:

| Alert | Threshold | Severity |
|---|---|---|
| Consumer lag | > 10,000 messages for 5 minutes | Warning |
| Consumer lag | > 100,000 messages for 5 minutes | Critical |
| DLS message received | Any | Warning |
| Producer send failure rate | > 1% over 5 minutes | Warning |
| Producer send failure rate | > 5% over 5 minutes | Critical |

---

## 11. Exceptions and Waivers

Teams unable to comply with any requirement in this document must submit an exception request through ServiceNow (form: `MSG-EXCEPTION-REQUEST`). Exception requests require:

1. Justification for non-compliance
2. Risk assessment
3. Target date for compliance
4. Approval from the requesting team's Engineering Manager
5. Approval from the Messaging Team lead

Exceptions are valid for a maximum of **6 months** and must be renewed.

---

## Appendix A: Migration from Apache Kafka

For detailed migration guidance, refer to **MIG-PLB-007 (Kafka-to-MyKafka Migration Playbook)**. Key concept mappings:

| Apache Kafka | MyKafka |
|---|---|
| Topic | Stream |
| Consumer Group | Reader Group |
| Partition | Segment |
| Broker | Node |
| Producer | Publisher (or Producer - both accepted) |
| Consumer | Reader (or Consumer - both accepted) |

---

## Revision History

| Version | Date | Author | Changes |
|---|---|---|---|
| 2.0 | 2024-06-01 | James Liu | Complete rewrite for MyKafka mandate. Supersedes CS-MSG-002. |
| 1.5 | 2024-01-10 | Messaging Team | Added MyKafka pilot program guidelines (since superseded) |
| 1.4 | 2023-09-01 | Messaging Team | Updated Kafka client version requirements |
| 1.3 | 2023-03-15 | Messaging Team | Aligned with CS-GEN-001 v3.0 |
| 1.0 | 2022-06-01 | Platform Engineering | Initial publication (as CS-MSG-002) |

---

*For questions regarding this standard, contact the Messaging Team at messaging-team@company.internal or via the #messaging-platform Slack channel.*
