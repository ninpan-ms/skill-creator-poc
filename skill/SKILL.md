---
name: kafka-to-mykafka-migration
description: Migrate Java projects from Apache Kafka to the internal MyKafka platform. Use this skill whenever the user mentions migrating from Kafka to MyKafka, converting Kafka code to MyKafka, replacing spring-kafka with mykafka-spring-boot-starter, or updating any Java service that currently uses Apache Kafka topics/consumers/producers to use MyKafka streams/readers/publishers. Also use when the user asks about MyKafka equivalents for Kafka concepts, or wants to update their pom.xml/build.gradle from kafka to mykafka dependencies.
---

# Kafka to MyKafka Migration

## Overview

This skill migrates Java (Spring Boot) projects from Apache Kafka to the company's internal MyKafka platform. MyKafka is a managed event streaming platform built on top of Kafka internals with different terminology, APIs, authentication, and configuration.

The migration touches **four areas** of a project, usually in this order:

1. **Dependencies** — swap Maven/Gradle artifacts
2. **Configuration** — rewrite `application.yml` from `spring.kafka.*` to `mykafka.*`
3. **Java code** — update imports, annotations, class names, and API calls
4. **Tests** — replace `@EmbeddedKafka` / `spring-kafka-test` with MyKafka test support

Before making any changes, read the project to understand its current Kafka usage: what topics it produces to and consumes from, what serialization it uses, whether it has custom error handlers or Kafka Streams, and what test infrastructure exists. Then apply the migration systematically, one area at a time. The order matters because later steps depend on earlier ones (you can't update code until dependencies are in place; you can't fix tests until code compiles).

## Key Terminology Mapping

MyKafka renames many Kafka concepts. Use this table as a quick mental translator throughout the migration — it's the #1 source of confusion for developers.

| Apache Kafka | MyKafka | Notes |
|---|---|---|
| Topic | **Stream** | Named `{domain}.{entity}.{event-type}`, e.g. `orders.order.created` |
| Partition | **Segment** (sometimes called Partition in SDK) | Default 6 in production |
| Consumer Group | **Reader Group** | |
| Offset | **Position** | Opaque tokens — you cannot do arithmetic on them |
| Producer | **Publisher** | |
| Consumer | **Reader** | |
| Broker | **Node** | |
| `bootstrap.servers` | `connectionPoints` / `cluster-address` / `endpoint` | Depends on config style; port is **9100** not 9092 |
| Schema Registry | **Built-in Schema Validation** | No separate service needed |

> **Important:** The exact property names and class names differ between the raw MyKafka SDK, the `mykafka-spring-boot-starter`, and the formal migration playbook. When in doubt, check `references/api-mapping.md` for the definitive mapping.

## Step 1: Update Dependencies

### Maven (pom.xml)

**Remove** all Apache Kafka dependencies:

```xml
<!-- REMOVE these -->
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-clients</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka-test</artifactId>
    <scope>test</scope>
</dependency>
```

**Add** MyKafka dependencies:

For Spring Boot projects (recommended):
```xml
<dependency>
    <groupId>com.company.platform</groupId>
    <artifactId>mykafka-spring-boot-starter</artifactId>
    <version>2.4.1</version>
</dependency>
<dependency>
    <groupId>com.company.platform</groupId>
    <artifactId>mykafka-spring-boot-starter-test</artifactId>
    <version>2.4.1</version>
    <scope>test</scope>
</dependency>
```

For non-Spring projects:
```xml
<dependency>
    <groupId>com.company.mykafka</groupId>
    <artifactId>mykafka-client-java</artifactId>
    <version>2.4.1</version>
</dependency>
<dependency>
    <groupId>com.company.mykafka</groupId>
    <artifactId>mykafka-test-support</artifactId>
    <version>2.4.1</version>
    <scope>test</scope>
</dependency>
```

### Gradle (build.gradle / build.gradle.kts)

```groovy
// Remove:
// implementation 'org.springframework.kafka:spring-kafka'
// testImplementation 'org.springframework.kafka:spring-kafka-test'

// Add (Spring Boot):
implementation 'com.company.platform:mykafka-spring-boot-starter:2.4.1'
testImplementation 'com.company.platform:mykafka-spring-boot-starter-test:2.4.1'
```

**Also add** the internal Maven repository if not already present:
```xml
<repository>
    <id>company-internal</id>
    <url>https://nexus.internal.company.com/repository/maven-releases/</url>
</repository>
```

After updating dependencies, verify that `mvn clean compile` or `gradle clean build` runs. Compilation errors are expected — they'll be fixed in the following steps.

## Step 2: Update Configuration (application.yml)

Replace the entire `spring.kafka.*` section with `mykafka.*` properties. The structure is different — don't try to do a find-and-replace; rewrite it.

### Template for Spring Boot Starter

```yaml
mykafka:
  endpoint: mykafka-dev.internal.company.com:9478   # NOT port 9092!
  namespace: dev-shared                               # NEW — required

  auth:
    service-account-id: svc-your-service-name         # NEW — required in staging/prod
    token-endpoint: https://iam.internal.company.com/oauth2/token  # NOT auth.internal.company.com

  reader:
    group-id: your-service-name-group
    initial-position: earliest                        # was: auto-offset-reset
    auto-acknowledge: false                           # was: enable-auto-commit (NOTE: default is false in MyKafka, true in Kafka)
    max-batch-size: 50                                # was: max.poll.records
    session-timeout-ms: 30000
    key-deserializer: string
    value-deserializer: json
    json:
      trusted-packages: "com.company.yourservice.model"

  writer:
    key-serializer: string
    value-serializer: json
    durability: full                                  # was: acks=all ("all"->"full", "1"->"leader", "0"->"none")
    max-retries: 3                                    # was: retries

  listener:
    concurrency: 3
    acknowledge-mode: manual                          # was: ack-mode (values: per-message, per-batch, manual, manual-immediate)
```

### Configuration Mapping Quick Reference

| `spring.kafka.*` | `mykafka.*` |
|---|---|
| `bootstrap-servers` | `endpoint` |
| *(no equivalent)* | `namespace` (**new, required**) |
| *(no equivalent)* | `auth.service-account-id` (**new**) |
| `consumer.group-id` | `reader.group-id` |
| `consumer.auto-offset-reset` | `reader.initial-position` |
| `consumer.enable-auto-commit` | `reader.auto-acknowledge` |
| `consumer.max-poll-records` | `reader.max-batch-size` |
| `producer.acks` | `writer.durability` |
| `producer.retries` | `writer.max-retries` |
| `producer.linger-ms` | `writer.linger-ms` |
| `producer.batch-size` | `writer.batch-size-bytes` |
| `listener.ack-mode` | `listener.acknowledge-mode` |
| `listener.concurrency` | `listener.concurrency` |

### Acknowledge Mode Mapping

| Spring Kafka | MyKafka |
|---|---|
| `RECORD` | `per-message` |
| `BATCH` | `per-batch` |
| `MANUAL` | `manual` |
| `MANUAL_IMMEDIATE` | `manual-immediate` |

### Per-Environment Config

Create profile-specific overrides. Key things that change per environment:
- `endpoint` — each environment has a different MyKafka cluster
- `namespace` — `dev-shared`, `staging-us-east-1`, `prod-us-east-1`, etc.
- `auth` — dev can use `auth.enabled: false` or shared tokens; staging/prod need real service accounts

### Remove old spring.kafka config

Delete the entire `spring.kafka` section from all profiles. Also delete any Kafka SSL/SASL properties — MyKafka uses token-based auth via the internal IAM service, not SASL/SSL.

### Remove old Kafka health indicator config

Replace:
```yaml
management:
  health:
    kafka:
      enabled: true
```
With:
```yaml
management:
  health:
    mykafka:
      enabled: true
```

## Step 3: Update Java Code

Work through the project file by file. The changes fall into these categories:

### 3a. Delete Kafka Configuration Classes

If the project has a `@Configuration` class that manually creates `ProducerFactory`, `ConsumerFactory`, `ConcurrentKafkaListenerContainerFactory`, etc., it can usually be **deleted entirely**. The `mykafka-spring-boot-starter` auto-configures everything from `application.yml`.

The only time you'd keep custom config is if there are multiple listener containers with different configurations (e.g., different deserializers per stream). In that case, rewrite using `MyKafkaListenerContainerFactory` — see `references/api-mapping.md` for details.

### 3b. Replace KafkaTemplate with MyKafkaTemplate

**Before:**
```java
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

kafkaTemplate.send("order-events", orderId, event);
```

**After:**
```java
import com.company.mykafka.spring.core.MyKafkaTemplate;
import com.company.mykafka.spring.core.WriteResult;

private final MyKafkaTemplate<String, OrderEvent> myKafkaTemplate;

myKafkaTemplate.write("orders.order-service.order-events", orderId, event);
```

Key changes:
- `KafkaTemplate` → `MyKafkaTemplate`
- `.send()` → `.write()`
- Topic name → Stream name (must follow `domain.service.stream-name` naming convention)
- `SendResult` → `WriteResult`
- The return type is still `CompletableFuture` but wraps `WriteResult`

### 3c. Replace ProducerRecord with MyKafka API

If the code builds `ProducerRecord` objects directly (e.g., to add headers):

**Before:**
```java
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;

ProducerRecord<String, OrderEvent> record = new ProducerRecord<>(TOPIC, key, value);
record.headers().add(new RecordHeader("correlation-id", id.getBytes(UTF_8)));
kafkaTemplate.send(record);
```

**After:**
```java
import com.company.mykafka.spring.core.MyKafkaTemplate;

// MyKafka headers are String→String (not byte arrays!)
Map<String, String> headers = Map.of(
    "mk-correlation-id", correlationId,
    "mk-origin-service", "order-service",
    "mk-timestamp", Instant.now().toString()
);

myKafkaTemplate.write("orders.order-service.order-events", key, value, headers);
```

**Important header changes:**
- Kafka headers are `byte[]` values → MyKafka headers are `String` values
- MyKafka lowercases all header keys (so `X-Correlation-ID` becomes `x-correlation-id`)
- Use `mk-` prefixed standard headers per company messaging standards

### 3d. Replace @KafkaListener with @MyKafkaListener

**Before:**
```java
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.apache.kafka.clients.consumer.ConsumerRecord;

@KafkaListener(topics = "payment-events", groupId = "order-service-payment-group",
               containerFactory = "paymentKafkaListenerContainerFactory")
public void onPaymentEvent(@Payload PaymentEvent event,
                           @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                           @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                           @Header(KafkaHeaders.OFFSET) long offset,
                           Acknowledgment ack) {
    // process
    ack.acknowledge();
}
```

**After:**
```java
import com.company.mykafka.spring.annotation.MyKafkaListener;
import com.company.mykafka.spring.support.Acknowledgment;
import com.company.mykafka.spring.support.MyKafkaRecord;

@MyKafkaListener(stream = "payments.payment-service.payment-events",
                 groupId = "order-service-payment-group")
public void onPaymentEvent(MyKafkaRecord<String, PaymentEvent> record,
                           Acknowledgment ack) {
    PaymentEvent event = record.value();
    // process
    ack.acknowledge();
}
```

Key changes:
- `@KafkaListener` → `@MyKafkaListener`
- `topics` → `stream` (singular — MyKafka listeners listen to one stream each)
- `containerFactory` — usually removable since auto-config handles it
- `ConsumerRecord` → `MyKafkaRecord`
- `Acknowledgment` import changes to `com.company.mykafka.spring.support.Acknowledgment`
- Kafka-specific header annotations (`KafkaHeaders.OFFSET`, etc.) need to change — use `record.position()`, `record.partition()`, etc.
- If the listener received a raw `String` (not a typed object), the same pattern applies with `MyKafkaRecord<String, String>`

**If a listener listens to multiple topics:** Split it into multiple `@MyKafkaListener` methods. MyKafka listeners are single-stream only.

### 3e. Replace @EnableKafka

Remove `@EnableKafka` from configuration classes — the `mykafka-spring-boot-starter` handles this automatically.

### 3f. Update Error Handlers

**Before:**
```java
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

new DefaultErrorHandler(new FixedBackOff(1000L, 3));
```

**After:**
```java
import com.company.mykafka.spring.error.MyKafkaErrorHandler;

MyKafkaErrorHandler.builder()
    .deadLetterStream("orders.order-service.order-events-dlq")
    .backoff(Duration.ofSeconds(1), 3)
    .build();
```

Dead letter streams follow the naming convention: `{original-stream-name}.dls`

### 3g. Update Logging References

Search the codebase for log messages referencing "Kafka", "topic", "offset", "consumer" and update terminology:
- "topic" → "stream"
- "offset" → "position"
- "consumer" / "consumer group" → "reader" / "reader group"
- "producer" → "publisher"
- Don't change the class/variable names in the same sweep — just user-facing strings and comments

### 3h. Remove All Old Kafka Imports

After making the code changes, search for any remaining imports from these packages and remove or replace them:
- `org.apache.kafka.*`
- `org.springframework.kafka.*`
- `kafka.*`

If any remain, they indicate missed migration spots.

## Step 4: Update Tests

### Replace @EmbeddedKafka

**Before:**
```java
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.EmbeddedKafkaBroker;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"order-events", "payment-events"})
class OrderServiceTest {
    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;
}
```

**After:**
```java
import com.company.mykafka.spring.test.EnableMyKafkaTest;
import com.company.mykafka.spring.test.MyKafkaTestSupport;

@SpringBootTest
@EnableMyKafkaTest
class OrderServiceTest {
    @Autowired
    private MyKafkaTestSupport testSupport;

    @BeforeEach
    void setUp() {
        testSupport.createStream("orders.order-service.order-events", 1);
        testSupport.createStream("payments.payment-service.payment-events", 1);
    }
}
```

### Replace Test Producers/Consumers

**Before:**
```java
import org.springframework.kafka.test.utils.KafkaTestUtils;

ConsumerRecords<String, OrderEvent> records =
    KafkaTestUtils.getRecords(testConsumer, Duration.ofSeconds(10));
```

**After:**
```java
testSupport.write("orders.order-service.order-events", "order-123",
    new OrderEvent("order-123", "CREATED"));

// Wait for async processing
await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
    // assert expected side effects
});
```

### Remove Kafka Test Configuration

Delete any `@ActiveProfiles("test")` configs that set Kafka-specific test properties. Instead, `@EnableMyKafkaTest` starts an in-memory MyKafka broker automatically.

## Stream Naming Convention

All MyKafka streams must follow this naming pattern:

```
{domain}.{entity}.{event-type}
```

Rules:
- All **lowercase**
- Only alphanumeric characters and hyphens in each segment
- **No underscores** (this trips people up)
- No trailing dots
- Domain must be from the approved registry

Common mappings:
| Old Kafka Topic | New MyKafka Stream |
|---|---|
| `order-events` | `orders.order-service.order-events` |
| `payment-events` | `payments.payment-service.payment-events` |
| `inventory-events` | `inventory.inventory-service.inventory-events` |

> The exact stream names depend on the team's domain. Ask the user if you're unsure what domain/service to use.

## Common Pitfalls

These are the issues that have bitten teams most often during migration. Check for each one before considering the migration complete:

1. **Port 9092 vs 9100/9478** — MyKafka uses port 9478 (starter) or 9100 (raw SDK), not Kafka's 9092. Connection refused errors usually mean the wrong port.

2. **Auto-commit default flipped** — Kafka defaults to `enable.auto.commit=true`. MyKafka defaults to `auto-acknowledge=false`. If your code relied on auto-commit, explicitly set it to `true` or you'll get message redelivery storms.

3. **Position ≠ Offset** — You cannot do arithmetic on MyKafka positions (they're opaque tokens). Remove any code that does `offset - N`, `offset + 1`, or compares offsets with `<`/`>`. Use the built-in lag metrics API instead.

4. **Header case sensitivity** — MyKafka lowercases all header keys. If downstream code does `headers.get("X-Correlation-ID")` it will fail. Update to `headers.get("x-correlation-id")`.

5. **Headers are String→String** — Kafka headers use `byte[]` values. MyKafka uses `String`. Base64-encode any binary header data.

6. **Session timeout** — MyKafka's default session timeout (10 seconds) is shorter than what many teams configure for Kafka (30-45 seconds). If your processing takes time, increase `session-timeout-ms` or you'll get constant rebalances.

7. **spring-kafka and mykafka-starter on classpath together** — Having both causes auto-configuration conflicts. Remove `spring-kafka` completely.

8. **Multi-topic listeners** — `@KafkaListener(topics = {"a", "b"})` needs to be split into separate `@MyKafkaListener` methods (one per stream).

9. **Serializer class names changed** — All `org.apache.kafka.common.serialization.*` and `org.springframework.kafka.support.serializer.*` classes are replaced by MyKafka equivalents. See `references/api-mapping.md`.

10. **Test dependency mismatch** — `spring-kafka-test` must be replaced with `mykafka-spring-boot-starter-test`. Similar annotations exist but they're incompatible at runtime.

## When NOT to Migrate (Yet)

Some patterns require special handling or aren't fully supported:

- **Kafka Streams** — MyKafka has `MkStreams` but the API is different and requires a code rewrite. The compatibility is not drop-in. Consult the Platform team.
- **Kafka Connect** — Use `MyKafka Bridge` as the equivalent. Requires connector reconfiguration.
- **Custom Kafka interceptors** — Must be rewritten for the MyKafka client API.

If the project uses any of these, flag it to the user before proceeding. Simple producer/consumer patterns are safe to migrate.

## Resources

### references/
- `api-mapping.md` — Complete class-by-class and method-by-method mapping between Kafka and MyKafka APIs
- `config-mapping.md` — Full configuration property mapping for both raw SDK and Spring Boot starter
- `pitfalls-and-lessons.md` — Extended collection of migration lessons learned from real team migrations

Read these reference files when you need detailed lookup information during the migration. The main SKILL.md above covers the most common cases; the references handle edge cases.
