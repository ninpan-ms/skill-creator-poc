# MyKafka Configuration Guide

**Last Updated:** 2024-06-10
**Owner:** Platform Engineering

---

## Overview

MyKafka uses a **builder pattern** for configuration (as of v2.0). The old `Properties`-based
configuration from v1.x is deprecated and will be removed in v3.0.

There are two main configuration objects:

- **`StreamConfig`** - used for publishers (and shared connection settings)
- **`ReaderGroupConfig`** - used for readers (extends StreamConfig with reader-specific settings)

## StreamConfig (Publisher Configuration)

`StreamConfig` is the primary configuration object for `MyKafkaPublisher`.

```java
StreamConfig config = StreamConfig.builder()
    .clusterAddress("mykafka-prod.internal.company.com:9100")
    .authToken("your-service-token")
    .build();
```

### Full Reference

| Builder Method | Type | Default | Description |
|---|---|---|---|
| `.clusterAddress(String)` | String | *required* | MyKafka cluster address in `host:port` format. Port is always 9100. |
| `.authToken(String)` | String | *required** | Static auth token for authentication |
| `.authTokenProvider(TokenProvider)` | TokenProvider | null | Dynamic token provider (use this for auto-rotation). Mutually exclusive with `.authToken()` |
| `.clientId(String)` | String | auto-generated | Unique identifier for this client instance. Used in logging and metrics. |
| `.batchSize(int)` | int | 16384 | Maximum batch size in bytes before sending |
| `.lingerMs(long)` | long | 5 | Time in ms to wait for additional messages before sending a batch |
| `.bufferMemory(long)` | long | 33554432 (32MB) | Total memory for buffering unsent messages |
| `.maxRequestSize(int)` | int | 1048576 (1MB) | Max size of a single publish request |
| `.retries(int)` | int | 3 | Number of retries for failed publishes |
| `.retryBackoffMs(long)` | long | 100 | Backoff time between retries in ms |
| `.compressionType(CompressionType)` | CompressionType | NONE | Compression: NONE, GZIP, SNAPPY, LZ4 |
| `.idempotenceEnabled(boolean)` | boolean | true | Enable idempotent publishing (exactly-once per partition) |
| `.schemaValidation(boolean)` | boolean | true | Enable client-side schema validation before publishing |
| `.requestTimeout(Duration)` | Duration | 30s | Timeout for individual publish requests |
| `.connectionTimeout(Duration)` | Duration | 10s | Timeout for establishing connection to cluster |
| `.metricPrefix(String)` | String | "mykafka" | Prefix for all metrics emitted by this client |

> *Either `.authToken()` or `.authTokenProvider()` is required. If both are set,
> `.authTokenProvider()` takes precedence.

### Example: Production Publisher Config

```java
StreamConfig config = StreamConfig.builder()
    .clusterAddress("mykafka-prod.internal.company.com:9100")
    .authTokenProvider(new VaultTokenProvider("mykafka/prod-publisher"))
    .clientId("order-service-publisher")
    .batchSize(32768)
    .lingerMs(10)
    .compressionType(CompressionType.LZ4)
    .retries(5)
    .retryBackoffMs(200)
    .idempotenceEnabled(true)
    .build();
```

## ReaderGroupConfig (Reader Configuration)

`ReaderGroupConfig` extends `StreamConfig` with additional settings for `MyKafkaReader`.

```java
ReaderGroupConfig config = ReaderGroupConfig.builder()
    .clusterAddress("mykafka-prod.internal.company.com:9100")
    .authToken("your-service-token")
    .groupId("order-processor-group")
    .build();
```

### Full Reference

All `StreamConfig` options are available, plus:

| Builder Method | Type | Default | Description |
|---|---|---|---|
| `.groupId(String)` | String | *required* | Reader group identifier. All readers with the same groupId share the stream. |
| `.enableAutoCommit(boolean)` | boolean | true | Automatically commit positions periodically |
| `.autoCommitInterval(Duration)` | Duration | 5s | How often to auto-commit positions |
| `.sessionTimeout(Duration)` | Duration | 30s | If no heartbeat in this time, reader is considered dead and partitions are reassigned |
| `.heartbeatInterval(Duration)` | Duration | 3s | How often to send heartbeats to the coordinator |
| `.maxReadBatchSize(int)` | int | 500 | Maximum number of messages returned by `readBatch()` |
| `.maxReadBytes(int)` | int | 52428800 (50MB) | Max bytes to fetch per `readBatch()` call |
| `.startPosition(StartPosition)` | StartPosition | LATEST | Where to start reading when no committed position exists: EARLIEST or LATEST |
| `.partitionAssignmentStrategy(AssignmentStrategy)` | AssignmentStrategy | COOPERATIVE_STICKY | How partitions are assigned: RANGE, ROUND_ROBIN, COOPERATIVE_STICKY |
| `.reassignmentCallback(ReassignmentCallback)` | ReassignmentCallback | null | Callback for partition reassignment events |
| `.maxPollInterval(Duration)` | Duration | 5min | Max time between `readBatch()`/`readNext()` calls before group coordinator triggers reassignment |
| `.isolationLevel(IsolationLevel)` | IsolationLevel | READ_COMMITTED | READ_COMMITTED or READ_UNCOMMITTED (for transactional streams) |

### Example: Production Reader Config

```java
ReaderGroupConfig config = ReaderGroupConfig.builder()
    .clusterAddress("mykafka-prod.internal.company.com:9100")
    .authTokenProvider(new VaultTokenProvider("mykafka/prod-reader"))
    .groupId("order-processor-group")
    .clientId("order-service-reader-" + instanceId)
    .enableAutoCommit(false)
    .sessionTimeout(Duration.ofSeconds(45))
    .startPosition(StartPosition.EARLIEST)
    .maxReadBatchSize(100)
    .partitionAssignmentStrategy(AssignmentStrategy.COOPERATIVE_STICKY)
    .build();
```

---

## Spring Boot YAML Configuration

If you're using the `mykafka-spring-boot-starter` (recommended for Spring Boot apps),
you can configure everything in `application.yml` using the `mykafka.*` property namespace.

### Basic application.yml

```yaml
mykafka:
  cluster-address: mykafka-dev.internal.company.com:9100
  auth-token: ${MYKAFKA_AUTH_TOKEN}

  publisher:
    client-id: my-app-publisher
    batch-size: 16384
    linger-ms: 5
    compression-type: lz4
    retries: 3
    idempotence-enabled: true
    schema-validation: true

  reader:
    group-id: my-app-reader-group
    enable-auto-commit: true
    auto-commit-interval: 5s
    session-timeout: 30s
    max-read-batch-size: 500
    start-position: latest
```

### Property Mapping

The Spring Boot properties map to the builder methods as follows:

| YAML Property | Builder Equivalent |
|---|---|
| `mykafka.cluster-address` | `.clusterAddress()` |
| `mykafka.auth-token` | `.authToken()` |
| `mykafka.publisher.client-id` | `.clientId()` (on StreamConfig) |
| `mykafka.publisher.batch-size` | `.batchSize()` |
| `mykafka.publisher.linger-ms` | `.lingerMs()` |
| `mykafka.publisher.compression-type` | `.compressionType()` |
| `mykafka.publisher.retries` | `.retries()` |
| `mykafka.publisher.idempotence-enabled` | `.idempotenceEnabled()` |
| `mykafka.publisher.schema-validation` | `.schemaValidation()` |
| `mykafka.reader.group-id` | `.groupId()` |
| `mykafka.reader.enable-auto-commit` | `.enableAutoCommit()` |
| `mykafka.reader.auto-commit-interval` | `.autoCommitInterval()` |
| `mykafka.reader.session-timeout` | `.sessionTimeout()` |
| `mykafka.reader.max-read-batch-size` | `.maxReadBatchSize()` |
| `mykafka.reader.start-position` | `.startPosition()` |

<!-- TODO: document mykafka.reader.isolation-level and mykafka.publisher.request-timeout
     these were added in 2.4.0 but haven't been doc'd yet - @jpark -->

---

## Environment-Specific Configuration

We recommend using Spring profiles to manage per-environment configuration.

### application-dev.yml

```yaml
mykafka:
  cluster-address: mykafka-dev.internal.company.com:9100
  auth-token: mk-dev-shared-token-2024

  publisher:
    retries: 1
    schema-validation: false  # schemas not enforced in dev

  reader:
    group-id: ${spring.application.name}-dev
    start-position: earliest  # useful for dev/testing
```

### application-staging.yml

```yaml
mykafka:
  cluster-address: mykafka-staging.internal.company.com:9100
  auth-token: ${MYKAFKA_AUTH_TOKEN}

  publisher:
    compression-type: lz4
    schema-validation: true

  reader:
    group-id: ${spring.application.name}-staging
    start-position: latest
```

### application-prod.yml

```yaml
mykafka:
  cluster-address: mykafka-prod.internal.company.com:9100
  auth-token: ${MYKAFKA_AUTH_TOKEN}

  publisher:
    client-id: ${spring.application.name}-publisher
    batch-size: 32768
    linger-ms: 10
    compression-type: lz4
    retries: 5
    idempotence-enabled: true
    schema-validation: true

  reader:
    group-id: ${spring.application.name}-prod
    enable-auto-commit: false  # manual commit for prod reliability
    session-timeout: 45s
    max-read-batch-size: 200
    start-position: latest
```

> **Important:** Never hardcode auth tokens in config files. Always use environment
> variables or Vault references. The SRE team will reject your deployment if they
> find hardcoded tokens during review.

---

## Cluster Addresses Reference

| Environment | Address | Notes |
|---|---|---|
| Development | `mykafka-dev.internal.company.com:9100` | Shared cluster, data wiped weekly on Sunday |
| Staging | `mykafka-staging.internal.company.com:9100` | Mirrors prod, data retained 3 days |
| Production | `mykafka-prod.internal.company.com:9100` | HA cluster, multi-AZ, 7-day retention |
| Production (EU) | `mykafka-prod-eu.internal.company.com:9100` | EU data residency, same config otherwise |

<!-- TODO: add AP region cluster, launching Q1 2025 - check with @lthomas -->

---

## Token-Based Authentication

MyKafka uses our internal auth service for authentication (not SASL like open-source Kafka).

### Static Token

The simplest approach - provide a token directly:

```java
StreamConfig.builder()
    .authToken("your-service-token")
    // ...
```

Tokens are obtained from the auth portal: https://auth-portal.internal.company.com/service-accounts

### Dynamic Token Provider

For production, use a `TokenProvider` to automatically refresh tokens:

```java
// Using Vault
StreamConfig.builder()
    .authTokenProvider(new VaultTokenProvider("secret/mykafka/prod"))
    // ...

// Custom provider
StreamConfig.builder()
    .authTokenProvider(() -> {
        // Your logic to fetch a fresh token
        return authService.getToken("mykafka-prod");
    })
    // ...
```

### Spring Boot Auto-Configuration

With the starter, if you're using Vault, it's even simpler:

```yaml
mykafka:
  auth:
    type: vault
    vault-path: secret/mykafka/prod
```

The starter will automatically create a `VaultTokenProvider` and wire it in.

---

## Advanced Configuration

### Custom Serializers

```java
StreamConfig config = StreamConfig.builder()
    .clusterAddress("mykafka-prod.internal.company.com:9100")
    .authToken("token")
    .keySerializer(new StringSerializer())
    .valueSerializer(new JsonSerializer<>(OrderEvent.class))
    .build();
```

### Custom Deserializers

```java
ReaderGroupConfig config = ReaderGroupConfig.builder()
    .clusterAddress("mykafka-prod.internal.company.com:9100")
    .authToken("token")
    .groupId("my-group")
    .keyDeserializer(new StringDeserializer())
    .valueDeserializer(new JsonDeserializer<>(OrderEvent.class))
    .build();
```

### Transactional Publishing

```java
StreamConfig config = StreamConfig.builder()
    .clusterAddress("mykafka-prod.internal.company.com:9100")
    .authToken("token")
    .transactionalId("order-service-tx-" + instanceId)
    .idempotenceEnabled(true)  // required for transactions
    .build();

MyKafkaPublisher publisher = new MyKafkaPublisher(config);
publisher.initTransactions();

try {
    publisher.beginTransaction();
    publisher.publish("order-events", orderId, orderJson);
    publisher.publish("audit-log", orderId, auditJson);
    publisher.commitTransaction();
} catch (Exception e) {
    publisher.abortTransaction();
    throw e;
}
```

---

## Deprecated Configuration (v1.x)

> **Warning:** Properties-based configuration is deprecated since v2.0 and will be removed
> in v3.0. Migrate to the builder pattern.

```java
// DON'T DO THIS (deprecated)
Properties props = new Properties();
props.put("mykafka.cluster.address", "mykafka-prod.internal.company.com:9100");
props.put("mykafka.auth.token", "your-token");
props.put("mykafka.publisher.batch.size", "16384");

MyKafkaPublisher publisher = new MyKafkaPublisher(props);  // deprecated constructor
```

If you still have v1.x properties-based config, the migration guide is here:
https://wiki.internal.company.com/display/PE/MyKafka+v2+Migration+Guide

---

*For questions about configuration, reach out to #mykafka-support on Slack.*
