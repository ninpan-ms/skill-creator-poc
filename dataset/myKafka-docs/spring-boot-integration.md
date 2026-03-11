# MyKafka Spring Boot Integration

**Last Updated:** 2024-09-30
**Owner:** Platform Engineering
**Status:** Production - Recommended approach for Spring Boot services

---

## Overview

The `mykafka-spring-boot-starter` provides auto-configuration, annotation-driven listeners,
and seamless integration with the Spring ecosystem. If you're building a Spring Boot service
that uses MyKafka, **this is the way to go**.

Features:
- Auto-configuration of `MyKafkaPublisher` and `MyKafkaReader` beans
- `@MyKafkaListener` annotation for declarative message handling
- Property-based configuration via `application.yml`
- Automatic token refresh (when using Vault integration)
- Health indicators and metrics auto-export
- Spring-managed lifecycle (proper startup/shutdown)

## Getting Started

### 1. Add the Dependency

```xml
<dependency>
    <groupId>com.company.mykafka</groupId>
    <artifactId>mykafka-spring-boot-starter</artifactId>
    <version>2.4.1</version>
</dependency>
```

```groovy
// Gradle
implementation 'com.company.mykafka:mykafka-spring-boot-starter:2.4.1'
```

> **Note:** This transitively includes `mykafka-client`. Do NOT add both dependencies -
> you'll get version conflicts.

### 2. Configure in application.yml

```yaml
mykafka:
  cluster-address: mykafka-dev.internal.company.com:9100
  auth-token: ${MYKAFKA_AUTH_TOKEN}

  publisher:
    client-id: ${spring.application.name}-publisher
    compression-type: lz4
    retries: 3

  reader:
    group-id: ${spring.application.name}-group
    enable-auto-commit: true
    auto-commit-interval: 5s
    start-position: latest
```

### 3. Use @MyKafkaListener

```java
import com.company.mykafka.spring.annotation.MyKafkaListener;
import com.company.mykafka.client.StreamMessage;

@Service
public class OrderEventHandler {

    @MyKafkaListener(streams = "order-events")
    public void handleOrderEvent(StreamMessage message) {
        String orderId = message.key();
        String payload = message.value();
        log.info("Received order event: {}", orderId);
        // process the message
    }
}
```

That's it. The starter handles connection setup, reader group management, and lifecycle.

---

## @MyKafkaListener Reference

### Basic Usage

```java
// Listen to a single stream
@MyKafkaListener(streams = "order-events")
public void handle(StreamMessage message) { ... }

// Listen to multiple streams
@MyKafkaListener(streams = {"order-events", "payment-events"})
public void handle(StreamMessage message) { ... }
```

### Annotation Attributes

| Attribute | Type | Default | Description |
|---|---|---|---|
| `streams` | `String[]` | *required* | Stream(s) to listen to |
| `groupId` | `String` | from config | Override the reader group ID for this listener |
| `concurrency` | `int` | 1 | Number of reader threads. Each thread gets its own `MyKafkaReader`. |
| `autoCommit` | `boolean` | from config | Override auto-commit setting |
| `startPosition` | `String` | from config | Override start position: "earliest" or "latest" |
| `errorHandler` | `String` | "" | Bean name of a custom `MkErrorHandler` |
| `containerFactory` | `String` | "" | Bean name of a custom `MyKafkaListenerContainerFactory` |

### Method Signatures

The `@MyKafkaListener` annotation supports several method signatures:

```java
// Just the message
@MyKafkaListener(streams = "order-events")
public void handle(StreamMessage message) { ... }

// Message with acknowledgment (for manual commit)
@MyKafkaListener(streams = "order-events", autoCommit = false)
public void handle(StreamMessage message, Acknowledgment ack) {
    process(message);
    ack.acknowledge();  // commits position for this message
}

// Batch mode - receive a MessageBatch
@MyKafkaListener(streams = "order-events", batchMode = true)
public void handle(MessageBatch batch) {
    for (StreamMessage msg : batch) {
        process(msg);
    }
}

// With headers
@MyKafkaListener(streams = "order-events")
public void handle(
    @Payload String value,
    @Header("correlationId") String correlationId,
    @StreamPartitionHeader StreamPartition partition
) { ... }

// Deserialized POJO (requires JsonDeserializer config)
@MyKafkaListener(streams = "order-events")
public void handle(@Payload OrderEvent event) {
    log.info("Order {} status: {}", event.getOrderId(), event.getStatus());
}
```

### Concurrency

Use the `concurrency` attribute to run multiple reader threads:

```java
// 3 reader threads, each assigned a subset of partitions
@MyKafkaListener(streams = "order-events", concurrency = 3)
public void handle(StreamMessage message) { ... }
```

> **Important:** `concurrency` should not exceed the number of partitions in the stream.
> Extra threads will be idle.

---

## Auto-Configured Beans

The starter auto-configures the following beans:

### MyKafkaPublisher

A singleton `MyKafkaPublisher` bean, configured from `mykafka.publisher.*` properties.
Inject it wherever you need to publish:

```java
@Service
public class OrderService {

    private final MyKafkaPublisher publisher;

    public OrderService(MyKafkaPublisher publisher) {
        this.publisher = publisher;
    }

    public void createOrder(Order order) {
        // ... business logic ...
        publisher.publish("order-events", order.getId(), toJson(order));
    }
}
```

### MyKafkaTemplate

A higher-level abstraction over `MyKafkaPublisher` with Spring-friendly features:

```java
@Service
public class OrderService {

    private final MyKafkaTemplate<String, OrderEvent> template;

    public OrderService(MyKafkaTemplate<String, OrderEvent> template) {
        this.template = template;
    }

    public void createOrder(Order order) {
        OrderEvent event = new OrderEvent(order, "CREATED");
        template.publish("order-events", order.getId(), event)
            .addCallback(
                result -> log.info("Published at position {}", result.position()),
                ex -> log.error("Publish failed", ex)
            );
    }
}
```

### MyKafkaAdmin

Auto-configured admin client for stream management:

```java
@Autowired
private MyKafkaAdmin admin;

// Create a stream programmatically
admin.createStream("new-stream", 6, Map.of("retention.ms", "604800000"));
```

---

## Configuration Reference

Full list of Spring Boot properties:

```yaml
mykafka:
  # Connection
  cluster-address: mykafka-prod.internal.company.com:9100
  auth-token: ${MYKAFKA_AUTH_TOKEN}

  # Or use Vault-based auth
  auth:
    type: vault                          # "token" or "vault"
    vault-path: secret/mykafka/prod      # Vault path for dynamic tokens

  # Publisher settings
  publisher:
    client-id: my-app-publisher
    batch-size: 16384
    linger-ms: 5
    buffer-memory: 33554432
    max-request-size: 1048576
    compression-type: lz4                # none, gzip, snappy, lz4
    retries: 3
    retry-backoff-ms: 100
    idempotence-enabled: true
    schema-validation: true
    request-timeout: 30s
    connection-timeout: 10s
    key-serializer: com.company.mykafka.serialization.StringSerializer
    value-serializer: com.company.mykafka.serialization.StringSerializer

  # Reader settings
  reader:
    group-id: my-app-group
    enable-auto-commit: true
    auto-commit-interval: 5s
    session-timeout: 30s
    heartbeat-interval: 3s
    max-read-batch-size: 500
    max-read-bytes: 52428800
    start-position: latest               # earliest or latest
    partition-assignment-strategy: cooperative-sticky
    max-poll-interval: 5m
    isolation-level: read-committed
    key-deserializer: com.company.mykafka.serialization.StringDeserializer
    value-deserializer: com.company.mykafka.serialization.StringDeserializer

  # Listener container settings
  listener:
    type: single                         # single or batch
    concurrency: 1
    ack-mode: batch                      # batch, record, manual, manual-immediate
    idle-event-interval: 30s
    no-poll-threshold: 3

  # Template settings
  template:
    default-stream: ""                   # default stream for MyKafkaTemplate.publish(key, value)

  # Health indicator
  health:
    enabled: true

  # Metrics
  metrics:
    enabled: true
    prefix: mykafka
```

---

## Listener Container Configuration

### Acknowledgment Modes

| Mode | Description |
|---|---|
| `batch` | (Default) Commit after all messages in the batch are processed |
| `record` | Commit after each message is processed |
| `manual` | You call `ack.acknowledge()` explicitly |
| `manual-immediate` | Like manual, but commits immediately (not batched) |

```yaml
mykafka:
  listener:
    ack-mode: manual  # for fine-grained control
```

### Custom Container Factory

For advanced use cases, define a custom `MyKafkaListenerContainerFactory`:

```java
@Configuration
public class MyKafkaConfig {

    @Bean
    public MyKafkaListenerContainerFactory<String, OrderEvent> orderListenerFactory(
            ReaderGroupConfig baseConfig) {

        MyKafkaListenerContainerFactory<String, OrderEvent> factory =
            new MyKafkaListenerContainerFactory<>();

        ReaderGroupConfig config = ReaderGroupConfig.builder(baseConfig)
            .valueDeserializer(new JsonDeserializer<>(OrderEvent.class))
            .sessionTimeout(Duration.ofSeconds(60))
            .build();

        factory.setReaderConfig(config);
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(AckMode.MANUAL);

        return factory;
    }
}
```

```java
@MyKafkaListener(streams = "order-events", containerFactory = "orderListenerFactory")
public void handle(OrderEvent event, Acknowledgment ack) {
    processOrder(event);
    ack.acknowledge();
}
```

---

## Error Handling in Spring Boot

### Default Behavior

By default, if a `@MyKafkaListener` method throws an exception:
1. The error is logged
2. The message position is **not** committed (if using manual ack)
3. The message will be redelivered on the next `readBatch()`

### Custom Error Handler

```java
@Bean
public MkErrorHandler myErrorHandler(MyKafkaPublisher publisher) {
    return MkErrorHandler.builder()
        .onTransientError(ErrorAction.RETRY, 3)
        .onPermanentError(ErrorAction.DEAD_LETTER)
        .deadLetterPublisher(publisher)
        .deadLetterStream("order-events-dls")
        .build();
}
```

```java
@MyKafkaListener(streams = "order-events", errorHandler = "myErrorHandler")
public void handle(StreamMessage message) {
    // If this throws, the error handler takes over
    processOrder(message);
}
```

### Retry with Spring Retry

You can also use Spring Retry for more control:

```java
@MyKafkaListener(streams = "order-events")
@Retryable(maxAttempts = 3, backoff = @Backoff(delay = 1000, multiplier = 2))
public void handle(StreamMessage message) {
    processOrder(message);
}

@Recover
public void recover(Exception e, StreamMessage message) {
    log.error("All retries exhausted for message at position {}", message.position());
    dlsPublisher.publish("order-events-dls", message.key(), message.value());
}
```

---

## Testing

### Unit Testing with MockMyKafka

```java
@SpringBootTest
@MockMyKafka  // disables real MyKafka connections
class OrderEventHandlerTest {

    @Autowired
    private MockMyKafkaPublisher mockPublisher;

    @Autowired
    private MockMyKafkaReader mockReader;

    @Test
    void shouldProcessOrderEvent() {
        // Simulate an incoming message
        StreamMessage message = StreamMessage.builder()
            .stream("order-events")
            .key("order-123")
            .value("{\"status\": \"CREATED\"}")
            .partition(0)
            .position(42)
            .build();

        mockReader.send("order-events", message);

        // Wait for processing
        await().atMost(5, SECONDS).untilAsserted(() -> {
            // Verify your handler processed it
            verify(orderService).processOrder(any());
        });
    }
}
```

### Integration Testing with Embedded MyKafka

For integration tests, use the embedded MyKafka broker:

```xml
<dependency>
    <groupId>com.company.mykafka</groupId>
    <artifactId>mykafka-test</artifactId>
    <version>2.4.1</version>
    <scope>test</scope>
</dependency>
```

```java
@SpringBootTest
@EmbeddedMyKafka(streams = {"order-events", "order-events-dls"}, partitions = 3)
class OrderServiceIntegrationTest {

    @Autowired
    private EmbeddedMyKafkaBroker embeddedBroker;

    @Autowired
    private MyKafkaPublisher publisher;

    @Test
    void shouldPublishAndConsumeOrderEvent() {
        publisher.publish("order-events", "order-123", "{\"status\": \"CREATED\"}");

        // Use test consumer to verify
        StreamMessage received = embeddedBroker.consumeOne("order-events",
            Duration.ofSeconds(10));

        assertThat(received.key()).isEqualTo("order-123");
        assertThat(received.value()).contains("CREATED");
    }
}
```

<!-- TODO: Add section on testcontainers-based testing. The mykafka-testcontainers module
     is in beta right now. See MYKAFKA-5102. @asingh is working on it. -->

---

## Migration from Raw SDK to Spring Boot Starter

If you're already using the raw `mykafka-client` and want to migrate to the starter:

### Step 1: Replace dependency

```xml
<!-- Remove this -->
<dependency>
    <groupId>com.company.mykafka</groupId>
    <artifactId>mykafka-client</artifactId>
</dependency>

<!-- Add this -->
<dependency>
    <groupId>com.company.mykafka</groupId>
    <artifactId>mykafka-spring-boot-starter</artifactId>
    <version>2.4.1</version>
</dependency>
```

### Step 2: Move config to application.yml

Replace your `StreamConfig.builder()` / `ReaderGroupConfig.builder()` code with YAML
properties. See the [Configuration Guide](configuration-guide.md) for the mapping.

### Step 3: Replace manual reader loops with @MyKafkaListener

Before:
```java
@Component
public class OrderProcessor implements CommandLineRunner {
    @Override
    public void run(String... args) {
        MyKafkaReader reader = new MyKafkaReader(config);
        reader.attach("order-events");
        while (running) {
            MessageBatch batch = reader.readBatch(Duration.ofSeconds(1));
            for (StreamMessage msg : batch) {
                process(msg);
            }
        }
    }
}
```

After:
```java
@Service
public class OrderProcessor {
    @MyKafkaListener(streams = "order-events")
    public void process(StreamMessage message) {
        // just the processing logic, no boilerplate
    }
}
```

### Step 4: Replace manual publisher creation with injection

Before:
```java
MyKafkaPublisher publisher = new MyKafkaPublisher(config);
publisher.publish("order-events", key, value);
```

After:
```java
@Autowired
private MyKafkaPublisher publisher;
// (or inject MyKafkaTemplate for the higher-level API)

publisher.publish("order-events", key, value);
```

---

## Common Issues

### "No qualifying bean of type MyKafkaPublisher"

Make sure you have `mykafka.cluster-address` configured. The auto-configuration won't
create the bean without it.

### "@MyKafkaListener not being invoked"

Common causes:
1. Missing `mykafka.reader.group-id` in config
2. The listener bean isn't being component-scanned
3. The stream doesn't exist (check logs for `StreamNotFoundException`)

### "Multiple @MyKafkaListener methods for the same stream"

This is supported! Each method gets its own reader group (unless you specify the same
`groupId`). Be aware that this means each listener consumes ALL messages independently.

### Startup is slow

The reader waits for a group coordinator assignment on startup. If the cluster is under
load, this can take up to 30 seconds. You can add this to your config to speed it up
(at the cost of more aggressive timeouts):

```yaml
mykafka:
  reader:
    session-timeout: 10s
    heartbeat-interval: 2s
```

### Port confusion with Kafka

We use port **9100**, not 9092. If you're seeing "Connection refused", triple-check
your `mykafka.cluster-address` ends with `:9100`.

---

## Compatibility Matrix

| mykafka-spring-boot-starter | Spring Boot | Java |
|---|---|---|
| 2.4.x | 3.1.x - 3.3.x | 17+ |
| 2.3.x | 3.0.x - 3.2.x | 17+ |
| 2.2.x | 2.7.x - 3.1.x | 11+ |
| 2.1.x | 2.6.x - 2.7.x | 11+ |

> **Note:** Spring Boot 2.x support is deprecated. We'll drop it in the next major release.
> Please upgrade to Spring Boot 3.x.

---

## Further Reading

- [Configuration Guide](configuration-guide.md) - complete property reference
- [Error Handling](error-handling.md) - mk-error-handler pattern
- [Monitoring](monitoring.md) - metrics and dashboards
- [Internal Wiki - Spring Boot Examples](https://wiki.internal.company.com/display/PE/MyKafka+Spring+Boot+Examples)
- [Example repo](https://github.internal.company.com/platform/mykafka-examples/tree/main/spring-boot)

---

*Maintained by the Platform Engineering team. For questions: #mykafka-support on Slack.*
