# Configuration Mapping: Apache Kafka → MyKafka

Complete property-by-property mapping for `application.yml`. Covers both the MyKafka Spring Boot Starter (`mykafka.*` properties) and the raw SDK configuration.

## Table of Contents
- [Spring Boot Starter Properties](#spring-boot-starter-properties)
- [Writer (Producer) Properties](#writer-producer-properties)
- [Reader (Consumer) Properties](#reader-consumer-properties)
- [Listener Properties](#listener-properties)
- [Auth Properties](#auth-properties)
- [Monitoring Properties](#monitoring-properties)
- [Value Conversions](#value-conversions)
- [Complete application.yml Template](#complete-applicationyml-template)
- [Raw SDK Configuration](#raw-sdk-configuration)

---

## Spring Boot Starter Properties

### Top-Level

| `spring.kafka.*` | `mykafka.*` | Default | Notes |
|---|---|---|---|
| `bootstrap-servers` | `endpoint` | — | Format: `host:port`. Port is 9478 (starter) or 9100 (raw SDK), not 9092 |
| *(N/A)* | `namespace` | — | **Required.** Environment namespace: `dev-shared`, `staging-us-east-1`, `prod-us-east-1` |
| *(N/A)* | `cluster-id` | auto-detect | Usually not needed; auto-detected from endpoint |
| `client-id` | `client-id` | app name | Service identifier |

---

## Writer (Producer) Properties

| `spring.kafka.producer.*` | `mykafka.writer.*` | Default | Notes |
|---|---|---|---|
| `key-serializer` | `key-serializer` | `string` | Shorthand: `string`, `json`, `avro`, `bytes` |
| `value-serializer` | `value-serializer` | `json` | Same shorthand values |
| `acks` | `durability` | `full` | See value conversion below |
| `retries` | `max-retries` | `3` | |
| `batch-size` | `batch-size-bytes` | `16384` | |
| `buffer-memory` | `buffer-memory-bytes` | `33554432` | |
| `properties.linger.ms` | `linger-ms` | `5` | Top-level property, not nested |
| `properties.max.block.ms` | `max-block-ms` | `5000` | |
| `properties.enable.idempotence` | `idempotent` | `true` | Default is `true` in MyKafka (was configurable in Kafka) |
| `properties.delivery.timeout.ms` | `write-timeout-ms` | `30000` | Note: 30s default, not 120s |
| `properties.max.request.size` | `max-message-size` | `1048576` | Platform limit may be lower |
| `compression-type` | `compression` | `none` | Values: `none`, `gzip`, `snappy`, `lz4`, `zstd` |
| `transaction-id-prefix` | `transaction-id-prefix` | — | Only needed for exactly-once |
| *(N/A)* | `default-stream` | — | Default stream for `.write(value)` without specifying stream |

### Durability (acks) Value Mapping

| `spring.kafka.producer.acks` | `mykafka.writer.durability` |
|---|---|
| `all` or `-1` | `full` |
| `1` | `leader` |
| `0` | `none` |

---

## Reader (Consumer) Properties

| `spring.kafka.consumer.*` | `mykafka.reader.*` | Default | Notes |
|---|---|---|---|
| `group-id` | `group-id` | — | Naming: `{service-name}-{function}-group` |
| `key-deserializer` | `key-deserializer` | `string` | Shorthand: `string`, `json`, `avro`, `bytes` |
| `value-deserializer` | `value-deserializer` | `json` | Same shorthand values |
| `auto-offset-reset` | `initial-position` | `latest` | Values: `earliest`, `latest` |
| `enable-auto-commit` | `auto-acknowledge` | `false` | **NOTE: default is flipped!** Kafka defaults to `true`, MyKafka to `false` |
| `auto-commit-interval` | `auto-acknowledge-interval-ms` | `5000` | Only matters if auto-acknowledge is true |
| `properties.max.poll.records` | `max-batch-size` | `500` | Note: default is 500 in MyKafka, 500 in Kafka |
| `properties.max.poll.interval.ms` | `max-poll-interval-ms` | `300000` | |
| `properties.session.timeout.ms` | `session-timeout-ms` | `10000` | **NOTE: MyKafka default (10s) is lower than typical Kafka configs (30s+)** |
| `properties.heartbeat.interval.ms` | `heartbeat-interval-ms` | `3000` | Should be < 1/3 of session-timeout-ms |
| `properties.fetch.min.bytes` | `fetch-min-bytes` | `1` | |
| `properties.fetch.max.wait.ms` | `fetch-max-wait-ms` | `500` | |
| `properties.spring.json.trusted.packages` | `json.trusted-packages` | `*` | Required for JSON deserialization |
| *(N/A)* | `json.default-type` | — | Fully qualified class name for JSON deserialization |

---

## Listener Properties

| `spring.kafka.listener.*` | `mykafka.listener.*` | Default | Notes |
|---|---|---|---|
| `ack-mode` | `acknowledge-mode` | `per-batch` | See mode mapping below |
| `concurrency` | `concurrency` | `1` | Threads per listener |
| `type` | `type` | `single` | `single` or `batch` |
| `poll-timeout` | `poll-timeout-ms` | `1000` | |
| `idle-event-interval` | `idle-event-interval-ms` | — | |

### Acknowledge Mode Mapping

| `spring.kafka.listener.ack-mode` | `mykafka.listener.acknowledge-mode` |
|---|---|
| `RECORD` | `per-message` |
| `BATCH` | `per-batch` |
| `TIME` | *(not supported — use per-batch with auto-acknowledge)* |
| `COUNT` | *(not supported — use per-batch with auto-acknowledge)* |
| `COUNT_TIME` | *(not supported — use per-batch with auto-acknowledge)* |
| `MANUAL` | `manual` |
| `MANUAL_IMMEDIATE` | `manual-immediate` |

---

## Auth Properties

These are new — no Kafka equivalent.

| Property | Default | Notes |
|---|---|---|
| `mykafka.auth.enabled` | `true` | Set to `false` for local dev |
| `mykafka.auth.service-account-id` | — | Required in staging/prod |
| `mykafka.auth.service-account-secret` | — | Or use `${MYKAFKA_SERVICE_ACCOUNT_SECRET}` |
| `mykafka.auth.token-endpoint` | `https://iam.internal.company.com/oauth2/token` | **Not** `auth.internal.company.com` |
| `mykafka.auth.token-refresh-buffer-seconds` | `300` | Refresh token 5 minutes before expiry |

### Removing Kafka SSL/SASL Properties

MyKafka uses token-based auth, NOT SSL/SASL. Remove all of these:

```yaml
# DELETE ALL OF THESE:
spring.kafka.properties.security.protocol
spring.kafka.properties.ssl.truststore.location
spring.kafka.properties.ssl.truststore.password
spring.kafka.properties.ssl.keystore.location
spring.kafka.properties.ssl.keystore.password
spring.kafka.properties.sasl.mechanism
spring.kafka.properties.sasl.jaas.config
```

---

## Monitoring Properties

| `spring.kafka.*` | `mykafka.monitoring.*` | Default | Notes |
|---|---|---|---|
| `management.health.kafka.enabled` | `management.health.mykafka.enabled` | `true` | |
| *(N/A)* | `mykafka.monitoring.metrics-enabled` | `true` | Exposes `mykafka.*` Micrometer metrics |
| *(N/A)* | `mykafka.monitoring.tracing-enabled` | `true` | OpenTelemetry trace propagation |

---

## Value Conversions

Quick reference for values that changed names between Kafka and MyKafka:

### Serializer Shorthand

| In YAML | Full Class |
|---|---|
| `string` | `com.company.mykafka.serializers.StringSerializer` / `StringDeserializer` |
| `json` | `com.company.mykafka.serializers.JsonSerializer` / `JsonDeserializer` |
| `avro` | `com.company.mykafka.serializers.AvroSerializer` / `AvroDeserializer` |
| `bytes` | `com.company.mykafka.serialization.ByteArraySerializer` / `ByteArrayDeserializer` |

---

## Complete application.yml Template

```yaml
# =============================
# MyKafka Configuration
# =============================
mykafka:
  endpoint: ${MYKAFKA_ENDPOINT:localhost:9478}
  namespace: ${MYKAFKA_NAMESPACE:dev-shared}
  client-id: ${spring.application.name}

  auth:
    enabled: ${MYKAFKA_AUTH_ENABLED:false}
    service-account-id: ${MYKAFKA_SERVICE_ACCOUNT_ID:}
    service-account-secret: ${MYKAFKA_SERVICE_ACCOUNT_SECRET:}
    token-endpoint: https://iam.internal.company.com/oauth2/token

  writer:
    key-serializer: string
    value-serializer: json
    durability: full
    max-retries: 3
    idempotent: true
    linger-ms: 5
    batch-size-bytes: 16384
    write-timeout-ms: 30000

  reader:
    group-id: ${spring.application.name}-group
    key-deserializer: string
    value-deserializer: json
    initial-position: earliest
    auto-acknowledge: false
    max-batch-size: 50
    session-timeout-ms: 30000
    heartbeat-interval-ms: 10000
    json:
      trusted-packages: "com.company.yourservice.model"

  listener:
    concurrency: 3
    acknowledge-mode: manual
    poll-timeout-ms: 1000

  monitoring:
    metrics-enabled: true
    tracing-enabled: true

# Health check
management:
  health:
    mykafka:
      enabled: true

# Logging
logging:
  level:
    com.company.mykafka: INFO
```

### Dev Profile Override

```yaml
---
spring:
  config:
    activate:
      on-profile: dev

mykafka:
  endpoint: localhost:9478
  namespace: local
  auth:
    enabled: false

logging:
  level:
    com.company.mykafka: DEBUG
```

### Production Profile Override

```yaml
---
spring:
  config:
    activate:
      on-profile: prod

mykafka:
  endpoint: mykafka-prod.internal.company.com:9478
  namespace: prod-us-east-1
  auth:
    enabled: true
    service-account-id: ${MYKAFKA_SERVICE_ACCOUNT_ID}
    service-account-secret: ${MYKAFKA_SERVICE_ACCOUNT_SECRET}
  writer:
    max-retries: 5
    linger-ms: 10
    batch-size-bytes: 32768
  reader:
    max-batch-size: 100
    session-timeout-ms: 45000
    heartbeat-interval-ms: 15000
```

---

## Raw SDK Configuration

For non-Spring projects using the raw `mykafka-client-java` SDK:

### Via Code (Builder Pattern)

```java
import com.company.mykafka.config.StreamConfig;
import com.company.mykafka.config.ReaderGroupConfig;

// Publisher config
StreamConfig publisherConfig = StreamConfig.builder()
    .clusterAddress("mykafka-dev.internal.company.com:9100")  // Note: port 9100, not 9478
    .stream("orders.order-service.order-events")
    .keySerializer(new StringSerializer())
    .valueSerializer(new JsonSerializer<>())
    .retries(3)
    .idempotenceEnabled(true)
    .build();

// Reader config
ReaderGroupConfig readerConfig = ReaderGroupConfig.builder()
    .clusterAddress("mykafka-dev.internal.company.com:9100")
    .groupId("order-service-process-orders-group")
    .streams(List.of("payments.payment-service.payment-events"))
    .keyDeserializer(new StringDeserializer())
    .valueDeserializer(new JsonDeserializer<>(PaymentEvent.class))
    .startPosition(StartPosition.EARLIEST)
    .enableAutoCommit(false)
    .sessionTimeout(Duration.ofSeconds(30))
    .build();
```

### Via Environment Variables

| Variable | Description |
|---|---|
| `MYKAFKA_ENDPOINT` | Cluster address (host:port) |
| `MYKAFKA_NAMESPACE` | Environment namespace |
| `MYKAFKA_AUTH_ENABLED` | Enable/disable auth |
| `MYKAFKA_SERVICE_ACCOUNT_ID` | Service account for auth |
| `MYKAFKA_SERVICE_ACCOUNT_SECRET` | Service account secret |
