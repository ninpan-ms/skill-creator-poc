# Migrating Spring Boot Apps from spring-kafka to mykafka-spring-boot-starter

**Author:** Sarah Martinez (@sarah.martinez), Order Processing Team
**Created:** 2024-08-20
**Last Updated:** 2024-09-08

> **UPDATED 2024-03-15: This now works with Spring Boot 3.2!** The `mykafka-spring-boot-starter` 2.1.0 release added Spring Boot 3.2 compatibility. If you're on an older starter version, upgrade first. Spring Boot 3.1 and below are still supported but 3.2 had some breaking changes in the auto-configuration that required starter changes.

---

Hey everyone! I just finished migrating our `order-processing-service` from `spring-kafka` to `mykafka-spring-boot-starter` and wanted to share a practical step-by-step guide. The official docs are... fine, but they don't cover a lot of the real-world gotchas you hit when migrating an existing Spring Boot app (as opposed to building a new one from scratch).

This guide assumes you're on Spring Boot 3.x with Java 17+. If you're still on Spring Boot 2.x, you need to upgrade first (and honestly, you should've upgraded already).

## Step 1: Update Dependencies

### Maven (pom.xml)

**Remove:**
```xml
<!-- DELETE THIS -->
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
```

**Add:**
```xml
<!-- ADD THIS -->
<dependency>
    <groupId>com.company.platform</groupId>
    <artifactId>mykafka-spring-boot-starter</artifactId>
    <version>2.1.0</version>
</dependency>
```

**Don't forget to also remove** any explicit `kafka-clients` dependency if you have one:
```xml
<!-- DELETE THIS TOO if you have it -->
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-clients</artifactId>
</dependency>
```

> **IMPORTANT:** If you have `spring-kafka-test` in your test dependencies, replace it with `mykafka-spring-boot-starter-test`:
> ```xml
> <dependency>
>     <groupId>com.company.platform</groupId>
>     <artifactId>mykafka-spring-boot-starter-test</artifactId>
>     <version>2.1.0</version>
>     <scope>test</scope>
> </dependency>
> ```

### Gradle (build.gradle)

```groovy
// Remove:
// implementation 'org.springframework.kafka:spring-kafka'

// Add:
implementation 'com.company.platform:mykafka-spring-boot-starter:2.1.0'
testImplementation 'com.company.platform:mykafka-spring-boot-starter-test:2.1.0'
```

After changing dependencies, do a `mvn clean compile` (or `gradle clean build`). You WILL get compilation errors. That's expected - we'll fix them in the next steps.

## Step 2: Update application.yml

Here's the big configuration mapping. Replace all `spring.kafka.*` properties with the `mykafka.*` equivalents.

### Configuration Mapping Table

| spring-kafka property | mykafka-starter property | Notes |
|----------------------|--------------------------|-------|
| `spring.kafka.bootstrap-servers` | `mykafka.endpoint` | Single endpoint, not a list |
| `spring.kafka.consumer.group-id` | `mykafka.reader.group-id` | "reader" not "consumer" |
| `spring.kafka.consumer.auto-offset-reset` | `mykafka.reader.initial-position` | Values: `earliest`, `latest` (no `none`) |
| `spring.kafka.consumer.enable-auto-commit` | `mykafka.reader.auto-acknowledge` | Different name, same concept |
| `spring.kafka.consumer.max-poll-records` | `mykafka.reader.max-batch-size` | |
| `spring.kafka.consumer.key-deserializer` | `mykafka.reader.key-deserializer` | Different class names (see below) |
| `spring.kafka.consumer.value-deserializer` | `mykafka.reader.value-deserializer` | Different class names (see below) |
| `spring.kafka.producer.key-serializer` | `mykafka.writer.key-serializer` | |
| `spring.kafka.producer.value-serializer` | `mykafka.writer.value-serializer` | |
| `spring.kafka.producer.acks` | `mykafka.writer.durability` | `all` -> `full`, `1` -> `leader`, `0` -> `none` |
| `spring.kafka.producer.retries` | `mykafka.writer.max-retries` | |
| `spring.kafka.producer.batch-size` | `mykafka.writer.batch-size-bytes` | |
| `spring.kafka.producer.linger-ms` | `mykafka.writer.linger-ms` | Same concept |
| `spring.kafka.listener.concurrency` | `mykafka.listener.concurrency` | Same concept |
| `spring.kafka.listener.ack-mode` | `mykafka.listener.acknowledge-mode` | Values differ (see below) |
| N/A | `mykafka.namespace` | **NEW** - required, no Kafka equivalent |
| N/A | `mykafka.auth.service-account-id` | **NEW** - required for staging/prod |
| N/A | `mykafka.auth.token-endpoint` | **NEW** - required for staging/prod |

### Serializer/Deserializer Class Mapping

| Kafka class | MyKafka class |
|------------|---------------|
| `StringSerializer` | `com.company.mykafka.serializers.StringSerializer` |
| `StringDeserializer` | `com.company.mykafka.serializers.StringDeserializer` |
| `JsonSerializer` | `com.company.mykafka.serializers.JsonSerializer` |
| `JsonDeserializer` | `com.company.mykafka.serializers.JsonDeserializer` |
| `KafkaAvroSerializer` | `com.company.mykafka.serializers.AvroSerializer` |
| `KafkaAvroDeserializer` | `com.company.mykafka.serializers.AvroDeserializer` |

> **Shortcut:** For String and JSON, you can just use the short names `string` and `json` in config instead of the FQCN. The starter resolves them automatically:
> ```yaml
> mykafka:
>   reader:
>     key-deserializer: string
>     value-deserializer: json
> ```

### Acknowledge Mode Mapping

| spring-kafka ack-mode | mykafka acknowledge-mode | Notes |
|----------------------|--------------------------|-------|
| `RECORD` | `per-message` | |
| `BATCH` | `per-batch` | This is the default in both |
| `MANUAL` | `manual` | |
| `MANUAL_IMMEDIATE` | `manual-immediate` | |
| `COUNT` | *(not supported)* | Use `per-batch` instead |
| `TIME` | *(not supported)* | Use `per-batch` instead |

### Example: Before and After

**Before (spring-kafka):**
```yaml
spring:
  kafka:
    bootstrap-servers: kafka.prod.internal:9092
    consumer:
      group-id: order-processing-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "com.company.orders.events"
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      acks: all
      retries: 3
    listener:
      concurrency: 4
      ack-mode: MANUAL
```

**After (mykafka-starter):**
```yaml
mykafka:
  endpoint: mykafka.prod.internal:9478
  namespace: prod-us-east-1
  auth:
    service-account-id: svc-order-processing
    token-endpoint: https://iam.internal.company.com/oauth2/token
  reader:
    group-id: order-processing-group
    initial-position: earliest
    key-deserializer: string
    value-deserializer: json
    json:
      trusted-packages: "com.company.orders.events"
  writer:
    key-serializer: string
    value-serializer: json
    durability: full
    max-retries: 3
  listener:
    concurrency: 4
    acknowledge-mode: manual
```

## Step 3: Update Listener Annotations

### Replace @KafkaListener with @MyKafkaListener

**Before:**
```java
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;

@KafkaListener(topics = "order-events", groupId = "order-processing-group")
public void handleOrderEvent(ConsumerRecord<String, OrderEvent> record, Acknowledgment ack) {
    // process
    ack.acknowledge();
}
```

**After:**
```java
import com.company.mykafka.spring.annotation.MyKafkaListener;
import com.company.mykafka.spring.support.Acknowledgment;

@MyKafkaListener(stream = "orders.order-service.order-events", groupId = "order-processing-group")
public void handleOrderEvent(MyKafkaRecord<String, OrderEvent> record, Acknowledgment ack) {
    // process
    ack.acknowledge();
}
```

**Key changes:**
- `@KafkaListener` -> `@MyKafkaListener`
- `topics` parameter -> `stream` parameter (singular! MyKafka listeners listen to one stream each)
- `ConsumerRecord` -> `MyKafkaRecord`
- `Acknowledgment` is from a different package
- Topic name -> Stream name (remember the `domain.service.stream` naming convention)

> **Gotcha:** If you have a `@KafkaListener` that listens to multiple topics, you need to split it into multiple `@MyKafkaListener` methods. MyKafka listeners are single-stream only. This was our biggest code change.

### Batch Listeners

**Before:**
```java
@KafkaListener(topics = "order-events", containerFactory = "batchFactory")
public void handleBatch(List<ConsumerRecord<String, OrderEvent>> records, Acknowledgment ack) {
    records.forEach(this::process);
    ack.acknowledge();
}
```

**After:**
```java
@MyKafkaListener(stream = "orders.order-service.order-events", batch = true)
public void handleBatch(List<MyKafkaRecord<String, OrderEvent>> records, Acknowledgment ack) {
    records.forEach(this::process);
    ack.acknowledge();
}
```

Note: No need for a separate container factory for batch mode. Just set `batch = true` on the annotation.

## Step 4: Update Producer/Template Usage

### Replace KafkaTemplate with MyKafkaTemplate

**Before:**
```java
import org.springframework.kafka.core.KafkaTemplate;

@Autowired
private KafkaTemplate<String, OrderEvent> kafkaTemplate;

public void publishEvent(OrderEvent event) {
    kafkaTemplate.send("order-events", event.getOrderId(), event)
        .whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to send", ex);
            }
        });
}
```

**After:**
```java
import com.company.mykafka.spring.core.MyKafkaTemplate;

@Autowired
private MyKafkaTemplate<String, OrderEvent> myKafkaTemplate;

public void publishEvent(OrderEvent event) {
    myKafkaTemplate.write("orders.order-service.order-events", event.getOrderId(), event)
        .whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to write", ex);
            }
        });
}
```

**Key changes:**
- `KafkaTemplate` -> `MyKafkaTemplate`
- `.send()` -> `.write()`
- Topic name -> Stream name
- Return type is still `CompletableFuture` but the result type is `WriteResult` instead of `SendResult`

> **Tip from experience:** If you have a lot of `kafkaTemplate.send()` calls scattered across your codebase, do a find-and-replace but then manually check each one. The stream names need to be updated and the error handling might reference Kafka-specific exception types.

## Step 5: Update Error Handling

If you have custom error handlers, they need to change:

**Before:**
```java
@Bean
public DefaultErrorHandler errorHandler() {
    return new DefaultErrorHandler(
        new DeadLetterPublishingRecoverer(kafkaTemplate),
        new FixedBackOff(1000L, 3)
    );
}
```

**After:**
```java
@Bean
public MyKafkaErrorHandler errorHandler() {
    return MyKafkaErrorHandler.builder()
        .deadLetterStream("orders.order-service.order-events-dlq")
        .backoff(Duration.ofSeconds(1), 3)
        .build();
}
```

The MyKafka starter has a simpler error handling model. The builder API is actually nicer than Spring Kafka's IMO. Dead letter streams are a first-class concept.

> **NOTE:** The official docs say you should use `@MyKafkaErrorHandler` annotation on the listener method. That works too, but I found the bean-based approach more flexible when you want different error handling for different listeners. The Platform team docs don't cover the bean approach well - I filed [PLAT-9203](https://jira.internal.company.com/browse/PLAT-9203) to get the docs updated.

## Step 6: Update Tests

### Replace EmbeddedKafka with MyKafkaTestSupport

**Before:**
```java
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"order-events"})
class OrderEventListenerTest {
    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;
    // ...
}
```

**After:**
```java
@SpringBootTest
@EnableMyKafkaTest
class OrderEventListenerTest {
    @Autowired
    private MyKafkaTestSupport testSupport;

    @BeforeEach
    void setup() {
        testSupport.createStream("orders.order-service.order-events", 1);
    }
    // ...
}
```

`@EnableMyKafkaTest` starts an in-memory MyKafka broker. It's faster than EmbeddedKafka actually - our test suite went from 45 seconds to 30 seconds.

### Test Producer/Consumer

```java
@Test
void shouldProcessOrderEvent() {
    // Produce a test message
    testSupport.write("orders.order-service.order-events", "order-123",
        new OrderEvent("order-123", "CREATED"));

    // Wait for processing
    await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
        // assert your expected side effects
    });
}
```

## Step 7: Remove Spring Kafka Configuration Classes

If you have any `@Configuration` classes that configure `ConsumerFactory`, `ProducerFactory`, `ConcurrentKafkaListenerContainerFactory`, etc., you can usually **delete them entirely**. The `mykafka-spring-boot-starter` auto-configures everything based on `application.yml` properties.

The only time you need custom configuration is if you have multiple listener containers with different configurations (e.g., different deserializers for different streams). In that case, see the [multi-listener configuration docs](https://docs.internal.company.com/mykafka/spring/multi-listener).

## Common Mistakes (Things I Wish I Knew)

1. **Forgetting to update `spring-kafka-test` to `mykafka-spring-boot-starter-test`.** Your tests will compile because the test annotations look similar, but they'll fail at runtime with confusing `NoClassDefFoundError`.

2. **Not removing spring-kafka from pom.xml.** If both `spring-kafka` and `mykafka-spring-boot-starter` are on the classpath, you get auto-configuration conflicts. Spring will try to create both Kafka and MyKafka beans and everything explodes. **Remove spring-kafka completely.**

3. **Using `topics` instead of `stream` in the annotation.** `@MyKafkaListener(topics = "...")` compiles (there's a deprecated `topics` alias) but logs a warning and may be removed in a future version. Use `stream`.

4. **Not updating the stream names.** Your old Kafka topic names won't work as MyKafka stream names. You need the `domain.service.stream-name` format.

5. **Forgetting about header case sensitivity.** If you read/write custom headers, remember MyKafka lowercases them. `record.headers().get("X-Correlation-ID")` won't find anything because the key is stored as `x-correlation-id`.

6. **RetryTemplate configuration doesn't carry over.** If you configured retries via Spring's `RetryTemplate`, that won't work with MyKafka listeners. Use the MyKafka error handler's built-in retry support instead.

## Where the Starter Differs from Official Docs

A few things I noticed where the `mykafka-spring-boot-starter` behavior differs from what the official MyKafka docs say:

- **Connection pooling:** The official docs say to configure `mykafka.connection.pool-size`. The Spring Boot starter ignores this and manages its own connection pool. Don't bother setting it.

- **Serializer configuration:** The official docs show configuring serializers programmatically. With the starter, just set them in `application.yml`. The starter handles the wiring.

- **Health checks:** The starter automatically adds a MyKafka health indicator to Spring Boot Actuator's `/health` endpoint. You don't need to configure this manually like the official docs suggest.

- **Metrics:** The starter auto-registers Micrometer metrics with the prefix `mykafka.` instead of the `com.company.mykafka.` prefix the official docs mention. This is intentional - it's shorter and consistent with Spring Boot conventions.

---

## Quick Migration Checklist

- [ ] Replace `spring-kafka` with `mykafka-spring-boot-starter` in pom.xml/build.gradle
- [ ] Replace `spring-kafka-test` with `mykafka-spring-boot-starter-test`
- [ ] Remove any explicit `kafka-clients` dependency
- [ ] Update `application.yml` from `spring.kafka.*` to `mykafka.*`
- [ ] Add `mykafka.namespace` and `mykafka.auth.*` config
- [ ] Replace all `@KafkaListener` with `@MyKafkaListener`
- [ ] Replace `ConsumerRecord` with `MyKafkaRecord`
- [ ] Replace `KafkaTemplate` with `MyKafkaTemplate`
- [ ] Replace `.send()` with `.write()`
- [ ] Update topic names to stream names
- [ ] Update error handlers
- [ ] Update tests to use `@EnableMyKafkaTest`
- [ ] Remove old Kafka `@Configuration` classes
- [ ] Check header key casing in your code
- [ ] Update import statements everywhere (IDE can help)
- [ ] Run tests locally
- [ ] Test in staging

---

Questions? Find me on Slack **@sarah.martinez** or in **#kafka-to-mykafka-migration**.

Also check out [Dave's lessons learned](mykafka-migration-lessons-learned.md) for non-Spring-specific migration gotchas. The offset/position thing will bite you regardless of framework.

*-- Sarah*
