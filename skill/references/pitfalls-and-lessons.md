# Pitfalls and Lessons Learned

Real-world migration issues compiled from team migrations across the company. These extend the common pitfalls section in SKILL.md with deeper detail and solutions.

## Table of Contents
- [Dependency Conflicts](#dependency-conflicts)
- [Configuration Mistakes](#configuration-mistakes)
- [Code Migration Gotchas](#code-migration-gotchas)
- [Testing Pitfalls](#testing-pitfalls)
- [Production Issues Post-Migration](#production-issues-post-migration)
- [Naming Convention Traps](#naming-convention-traps)

---

## Dependency Conflicts

### spring-kafka and mykafka-starter on classpath

**Symptom:** `BeanCreationException`, `NoUniqueBeanDefinitionException`, or mysterious `ClassCastException` at startup.

**Cause:** Both `spring-kafka` and `mykafka-spring-boot-starter` define auto-configuration for messaging beans. When both are on the classpath, Spring tries to wire both and they clash.

**Fix:** Remove `spring-kafka` and `spring-kafka-test` completely. Also check transitive dependencies — some libraries pull in `spring-kafka` transitively. Use `mvn dependency:tree | grep kafka` or `gradle dependencies --configuration runtimeClasspath | grep kafka` to verify.

### Kafka client version mismatch

**Symptom:** `NoSuchMethodError` or `NoClassDefFoundError` referencing Kafka internals.

**Cause:** The MyKafka SDK internally uses a specific Kafka client version. If another dependency brings in a different Kafka client version, you get classpath conflicts.

**Fix:** Exclude `kafka-clients` from any transitive dependency that pulls it in:
```xml
<exclusions>
    <exclusion>
        <groupId>org.apache.kafka</groupId>
        <artifactId>kafka-clients</artifactId>
    </exclusion>
</exclusions>
```

---

## Configuration Mistakes

### Wrong port (9092 vs 9478/9100)

**Symptom:** `ConnectionRefusedException` or timeout connecting to MyKafka.

**Explanation:**
- Apache Kafka uses port `9092`
- MyKafka Spring Boot Starter uses port `9478`
- MyKafka raw SDK uses port `9100`
- MyKafka admin API uses port `9479`

Teams often copy the old port by muscle memory.

### Wrong auth endpoint

**Symptom:** `TokenExpiredException` or `AuthenticationException` even though credentials are correct.

**Explanation:** There are two auth endpoints at the company:
- `iam.internal.company.com/oauth2/token` ← **correct** for MyKafka
- `auth.internal.company.com` ← **wrong** — legacy endpoint, doesn't support MyKafka tokens

### auto-acknowledge default flip

**Symptom:** Messages are redelivered endlessly, or messages are lost.

**Explanation:**
- Kafka's `enable.auto.commit` defaults to `true`
- MyKafka's `auto-acknowledge` defaults to `false`

If your old code relied on auto-commit (never called `ack.acknowledge()` explicitly), you need to either:
1. Set `auto-acknowledge: true` in config, or
2. Add explicit `ack.acknowledge()` calls in every listener method

### Missing namespace

**Symptom:** `NamespaceRequiredException` at startup.

**Explanation:** Kafka has no concept of namespaces. MyKafka requires one. Always set `mykafka.namespace`.

### Session timeout too low

**Symptom:** `ShardRebalanceException` / constant consumer rebalances, especially under load.

**Explanation:** MyKafka defaults to 10 second session timeout. Many Kafka configs use 30-45 seconds. If your message processing takes more than 10 seconds (e.g., database writes, HTTP calls to other services), increase `session-timeout-ms` to at least 30000.

---

## Code Migration Gotchas

### Offset arithmetic

**Symptom:** `ClassCastException` or `UnsupportedOperationException` when trying to do math with positions.

**Explanation:** Kafka offsets are `long` values — you can do `offset + 1`, `offset - 10`, compare with `<`/`>`. MyKafka positions are opaque tokens (base64-encoded strings). The following patterns must be removed:

```java
// ❌ These DON'T work with MyKafka:
long nextOffset = record.offset() + 1;
if (record.offset() > lastProcessedOffset) { ... }
consumer.seek(partition, record.offset() - 100);
```

Replace with MyKafka's position-based API or the lag metrics API.

### Header byte[] vs String

**Symptom:** Headers appear empty or contain garbage characters.

**Explanation:** Kafka headers are `String` → `byte[]`. MyKafka headers are `String` → `String`. Code that manually converts headers to/from byte arrays will break:

```java
// ❌ Old Kafka pattern:
record.headers().add(new RecordHeader("key", value.getBytes(UTF_8)));
String val = new String(record.headers().lastHeader("key").value(), UTF_8);

// ✅ New MyKafka pattern:
headers.put("key", value);  // just strings
String val = record.headers().get("key");
```

### Header key case sensitivity

**Symptom:** `NullPointerException` when reading headers that "should" exist.

**Explanation:** MyKafka lowercases all header keys automatically. If your code does `headers.get("X-Correlation-ID")`, it will return `null` because the key is stored as `x-correlation-id`.

### Multi-topic @KafkaListener

**Symptom:** Compilation error — `@MyKafkaListener` only accepts a single `stream` attribute.

**Explanation:** `@KafkaListener(topics = {"topic1", "topic2"})` must be split into separate `@MyKafkaListener` methods:

```java
// ❌ Doesn't work:
@MyKafkaListener(stream = {"stream1", "stream2"})

// ✅ Split into two methods:
@MyKafkaListener(stream = "domain.service.stream1", groupId = "...")
public void onStream1(...) { ... }

@MyKafkaListener(stream = "domain.service.stream2", groupId = "...")
public void onStream2(...) { ... }
```

### ConsumerRecord field access

**Symptom:** Method not found errors.

**Explanation:** `ConsumerRecord` has methods like `.topic()`, `.partition()`, `.offset()`. The MyKafka equivalent `MyKafkaRecord` uses `.stream()`, `.partition()`, `.position()`. It's easy to miss some of these when doing find-and-replace.

### ErrorHandlingDeserializer removal

**Symptom:** Compilation error referencing `ErrorHandlingDeserializer`.

**Explanation:** Kafka requires wrapping deserializers in `ErrorHandlingDeserializer` to handle poison pill messages. MyKafka handles this internally — the reader automatically catches deserialization errors and routes them to the dead letter stream. Remove all references to `ErrorHandlingDeserializer`.

---

## Testing Pitfalls

### EmbeddedKafka not replaced

**Symptom:** Test compilation fails because `@EmbeddedKafka` annotation is not found.

**Fix:** Replace with `@EnableMyKafkaTest`. Key differences:
- `@EmbeddedKafka(topics = {...})` — topics auto-created
- `@EnableMyKafkaTest` — streams must be created explicitly in `@BeforeEach`

### Test profile configuration

**Symptom:** Tests fail with `ConnectionRefusedException` trying to connect to `localhost:9092`.

**Explanation:** The old test profile still has `spring.kafka.bootstrap-servers=localhost:9092`. Replace with MyKafka test config:

```yaml
# application-test.yml
mykafka:
  endpoint: localhost:0  # @EnableMyKafkaTest overrides this
  namespace: test
  auth:
    enabled: false
```

### KafkaTestUtils replacement

**Symptom:** `KafkaTestUtils` class not found after removing `spring-kafka-test`.

**Fix:** Replace `KafkaTestUtils.getRecords()` with:
```java
@Autowired
private MyKafkaTestSupport testSupport;

// Write a test message
testSupport.write("stream-name", "key", payload);

// Read messages (for assertion)
List<MyKafkaRecord<String, MyType>> records = testSupport.read("stream-name", Duration.ofSeconds(5));
```

### Testcontainers compatibility

If using Testcontainers with `KafkaContainer`, you have two options:
1. Use MyKafka's built-in `@EnableMyKafkaTest` (preferred — no Docker needed)
2. Use Testcontainers with the `mykafka-compat-layer` (for integration tests that need a real broker):

```java
@Container
static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.0"));

@DynamicPropertySource
static void kafkaProperties(DynamicPropertyRegistry registry) {
    registry.add("mykafka.mode", () -> "compat");
    registry.add("mykafka.compat.kafka-bootstrap-servers", kafka::getBootstrapServers);
    registry.add("mykafka.auth.enabled", () -> "false");
}
```

---

## Production Issues Post-Migration

### Dead letter stream not configured

**Symptom:** Failed messages block the consumer, causing lag to build up.

**Explanation:** In Kafka, dead letter topic handling was optional. In MyKafka, all consumers are expected to have a dead letter stream configured per company standards.

**Fix:** Add DLS config for every consumer:
```yaml
mykafka:
  reader:
    dead-letter-stream-suffix: ".dls"  # Auto-creates DLS name from stream name
```

### Monitoring dashboard references

**Symptom:** Grafana dashboards show no data after migration.

**Explanation:** MyKafka metrics use different metric names:
- Kafka: `kafka.consumer.*`, `kafka.producer.*`
- MyKafka: `mykafka.consumer.*`, `mykafka.producer.*`

Update all dashboard queries and alerts to use the new metric names.

### Docker Compose still has Zookeeper + Kafka

**Symptom:** Local dev still starts Kafka instead of MyKafka emulator.

**Fix:** Update `docker-compose.yml`:
```yaml
# Remove zookeeper and kafka services, replace with:
services:
  mykafka:
    image: nexus.internal.company.com/mykafka-local:2.4.1-emulator
    ports:
      - "9478:9478"
      - "9479:9479"
    environment:
      MYKAFKA_LOCAL_AUTH_DISABLED: "true"
      MYKAFKA_LOCAL_DEFAULT_SHARDS: 4
```

Or keep Kafka locally and use the compatibility shim (what most teams do).

---

## Naming Convention Traps

### Underscores in stream names

**Symptom:** `StreamNotFoundException` even though the stream looks correct.

**Explanation:** MyKafka stream names must use **hyphens**, not underscores. A topic named `order_events` in Kafka must become `orders.order-service.order-events` (with hyphens) in MyKafka.

### Old topic names used as stream names

**Symptom:** `StreamNameValidationException` at startup.

**Explanation:** MyKafka enforces the `{domain}.{entity}.{event-type}` naming convention. You cannot use old Kafka topic names like `order-events` directly.

### Consumer group → Reader group naming

**Symptom:** Warning logs about non-standard reader group names.

**Explanation:** MyKafka expects reader groups named `{service-name}-{function}-group`. Old Kafka consumer group names like `orderServiceConsumerGroup` should be renamed to follow the convention, e.g., `order-service-process-payments-group`.
