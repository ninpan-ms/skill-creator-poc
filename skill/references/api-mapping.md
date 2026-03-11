# API Mapping: Apache Kafka → MyKafka

This is the complete class-by-class mapping between Apache Kafka / Spring Kafka classes and their MyKafka equivalents. Use this as a lookup reference during code migration.

## Table of Contents
- [Package Mapping](#package-mapping)
- [Core Client Classes](#core-client-classes)
- [Spring Boot Annotations](#spring-boot-annotations)
- [Configuration Classes](#configuration-classes)
- [Message / Record Classes](#message--record-classes)
- [Serialization](#serialization)
- [Error Handling](#error-handling)
- [Callback Interfaces](#callback-interfaces)
- [Test Support](#test-support)
- [Admin API](#admin-api)
- [Method-Level Mapping](#method-level-mapping)

---

## Package Mapping

| Kafka Package | MyKafka Package |
|---|---|
| `org.apache.kafka.clients.producer` | `com.company.mykafka.client` (raw SDK) or `com.company.mykafka.spring.core` (Spring) |
| `org.apache.kafka.clients.consumer` | `com.company.mykafka.client` (raw SDK) or `com.company.mykafka.spring.core` (Spring) |
| `org.apache.kafka.common` | `com.company.mykafka.common` |
| `org.apache.kafka.common.serialization` | `com.company.mykafka.serialization` or `com.company.mykafka.serializers` |
| `org.springframework.kafka.core` | `com.company.mykafka.spring.core` |
| `org.springframework.kafka.annotation` | `com.company.mykafka.spring.annotation` |
| `org.springframework.kafka.support` | `com.company.mykafka.spring.support` |
| `org.springframework.kafka.listener` | `com.company.mykafka.spring.listener` |
| `org.springframework.kafka.config` | `com.company.mykafka.spring.config` |
| `org.springframework.kafka.test` | `com.company.mykafka.spring.test` |

---

## Core Client Classes

### Raw SDK

| Kafka | MyKafka | Notes |
|---|---|---|
| `KafkaProducer<K,V>` | `MyKafkaPublisher` | Thread-safe, reusable |
| `KafkaConsumer<K,V>` | `MyKafkaReader` | NOT thread-safe (one per thread) |
| `AdminClient` | `MyKafkaAdminClient` | Created via `MyKafkaAdminClient.create(config)` |
| `ProducerRecord<K,V>` | *(use method params directly)* | MyKafka publisher methods take stream, key, value, headers as separate params |
| `ConsumerRecord<K,V>` | `StreamMessage` | Immutable message representation |
| `ConsumerRecords<K,V>` | `MessageBatch` | Implements `Iterable<StreamMessage>` |
| `RecordMetadata` | `PublishResult` | Returned after successful publish |

### Spring Boot

| Spring Kafka | MyKafka Spring | Notes |
|---|---|---|
| `KafkaTemplate<K,V>` | `MyKafkaTemplate<K,V>` | `.send()` → `.write()` |
| `ConsumerRecord<K,V>` | `MyKafkaRecord<K,V>` | In listener method signatures |
| `SendResult<K,V>` | `WriteResult<K,V>` | Returned by `.write()` |
| `ProducerFactory<K,V>` | *(auto-configured)* | Not needed with starter |
| `DefaultKafkaProducerFactory<K,V>` | *(auto-configured)* | Not needed with starter |
| `ConsumerFactory<K,V>` | *(auto-configured)* | Not needed with starter |
| `DefaultKafkaConsumerFactory<K,V>` | *(auto-configured)* | Not needed with starter |
| `ConcurrentKafkaListenerContainerFactory<K,V>` | `MyKafkaListenerContainerFactory<K,V>` | Usually not needed; auto-configured |

---

## Spring Boot Annotations

| Spring Kafka | MyKafka | Notes |
|---|---|---|
| `@EnableKafka` | *(remove — auto-configured)* | Starter handles this |
| `@KafkaListener` | `@MyKafkaListener` | See attribute mapping below |
| `@KafkaHandler` | `@MyKafkaHandler` | For multi-method listeners |

### @KafkaListener → @MyKafkaListener Attribute Mapping

| `@KafkaListener` attribute | `@MyKafkaListener` attribute | Notes |
|---|---|---|
| `topics` | `stream` | **Singular** — one stream per listener |
| `topics` (multiple) | *(split into multiple methods)* | Multi-stream not supported |
| `groupId` | `groupId` | Same |
| `containerFactory` | `containerFactory` | Usually removable |
| `concurrency` | `concurrency` | Same |
| `autoStartup` | `autoStartup` | Same |
| `errorHandler` | `errorHandler` | Bean name of `MyKafkaErrorHandler` |
| *(N/A)* | `batch` | Set `true` for batch mode (replaces factory config) |

### Listener Method Signature Changes

**Parameter types:**

| Spring Kafka | MyKafka |
|---|---|
| `ConsumerRecord<K,V> record` | `MyKafkaRecord<K,V> record` |
| `@Payload V value` | `@Payload V value` (same) |
| `@Header(KafkaHeaders.RECEIVED_TOPIC) String topic` | `record.stream()` |
| `@Header(KafkaHeaders.RECEIVED_PARTITION) int partition` | `record.partition()` |
| `@Header(KafkaHeaders.OFFSET) long offset` | `record.position()` |
| `Acknowledgment ack` | `Acknowledgment ack` (different import!) |
| `List<ConsumerRecord<K,V>>` (batch) | `List<MyKafkaRecord<K,V>>` (batch) |

**Acknowledgment import change:**
- Before: `org.springframework.kafka.support.Acknowledgment`
- After: `com.company.mykafka.spring.support.Acknowledgment`

---

## Configuration Classes

| Kafka | MyKafka | Notes |
|---|---|---|
| `ProducerConfig` | `StreamConfig.Builder` | Builder pattern, not properties map |
| `ConsumerConfig` | `ReaderGroupConfig.Builder` | Builder pattern |
| `Properties` (v1.x) | *(deprecated)* | Use builder pattern |

### ProducerConfig → StreamConfig Builder

| `ProducerConfig.*` constant | `StreamConfig.builder().*` method |
|---|---|
| `BOOTSTRAP_SERVERS_CONFIG` | `.clusterAddress(String)` |
| `KEY_SERIALIZER_CLASS_CONFIG` | `.keySerializer(Serializer)` |
| `VALUE_SERIALIZER_CLASS_CONFIG` | `.valueSerializer(Serializer)` |
| `ACKS_CONFIG` | *(use Spring property `writer.durability`)* |
| `RETRIES_CONFIG` | `.retries(int)` |
| `ENABLE_IDEMPOTENCE_CONFIG` | `.idempotenceEnabled(boolean)` |
| `LINGER_MS_CONFIG` | `.lingerMs(long)` |
| `BATCH_SIZE_CONFIG` | `.batchSize(int)` |
| `BUFFER_MEMORY_CONFIG` | `.bufferMemory(long)` |
| `MAX_REQUEST_SIZE_CONFIG` | `.maxRequestSize(int)` |
| `MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION` | *(not configurable — handled internally)* |

### ConsumerConfig → ReaderGroupConfig Builder

| `ConsumerConfig.*` constant | `ReaderGroupConfig.builder().*` method |
|---|---|
| `BOOTSTRAP_SERVERS_CONFIG` | `.clusterAddress(String)` |
| `GROUP_ID_CONFIG` | `.groupId(String)` |
| `AUTO_OFFSET_RESET_CONFIG` | `.startPosition(StartPosition)` |
| `ENABLE_AUTO_COMMIT_CONFIG` | `.enableAutoCommit(boolean)` |
| `AUTO_COMMIT_INTERVAL_MS_CONFIG` | `.autoCommitInterval(Duration)` |
| `MAX_POLL_RECORDS_CONFIG` | `.maxReadBatchSize(int)` |
| `SESSION_TIMEOUT_MS_CONFIG` | `.sessionTimeout(Duration)` |
| `HEARTBEAT_INTERVAL_MS_CONFIG` | `.heartbeatInterval(Duration)` |
| `KEY_DESERIALIZER_CLASS_CONFIG` | `.keyDeserializer(Deserializer)` |
| `VALUE_DESERIALIZER_CLASS_CONFIG` | `.valueDeserializer(Deserializer)` |

---

## Message / Record Classes

### StreamMessage (replaces ConsumerRecord)

| `ConsumerRecord<K,V>` method | `StreamMessage` method |
|---|---|
| `.topic()` | `.stream()` |
| `.partition()` | `.partition()` |
| `.offset()` | `.position()` |
| `.timestamp()` | `.timestamp()` |
| `.key()` | `.key()` |
| `.value()` | `.value()` |
| `.headers()` | `.headers()` (returns `List<MessageHeader>`, not `Headers`) |

### PublishResult (replaces RecordMetadata)

| `RecordMetadata` method | `PublishResult` method |
|---|---|
| `.topic()` | `.stream()` |
| `.partition()` | `.partition()` |
| `.offset()` | `.position()` |
| `.timestamp()` | `.timestamp()` |
| `.serializedKeySize()` | `.serializedKeySize()` |
| `.serializedValueSize()` | `.serializedValueSize()` |

---

## Serialization

### Class Mapping

| Kafka Serializer/Deserializer | MyKafka Equivalent |
|---|---|
| `org.apache.kafka.common.serialization.StringSerializer` | `com.company.mykafka.serializers.StringSerializer` |
| `org.apache.kafka.common.serialization.StringDeserializer` | `com.company.mykafka.serializers.StringDeserializer` |
| `org.springframework.kafka.support.serializer.JsonSerializer` | `com.company.mykafka.serializers.JsonSerializer` |
| `org.springframework.kafka.support.serializer.JsonDeserializer` | `com.company.mykafka.serializers.JsonDeserializer` |
| `io.confluent.kafka.serializers.KafkaAvroSerializer` | `com.company.mykafka.serializers.AvroSerializer` |
| `io.confluent.kafka.serializers.KafkaAvroDeserializer` | `com.company.mykafka.serializers.AvroDeserializer` |
| `org.apache.kafka.common.serialization.ByteArraySerializer` | `com.company.mykafka.serialization.ByteArraySerializer` |
| `org.apache.kafka.common.serialization.ByteArrayDeserializer` | `com.company.mykafka.serialization.ByteArrayDeserializer` |
| `ErrorHandlingDeserializer` | *(built into MyKafka reader)* | Poison pill handling is automatic |

### YAML Shorthand

In `application.yml`, MyKafka supports short names:
- `string` → `com.company.mykafka.serializers.StringSerializer/Deserializer`
- `json` → `com.company.mykafka.serializers.JsonSerializer/Deserializer`
- `avro` → `com.company.mykafka.serializers.AvroSerializer/AvroDeserializer`

---

## Error Handling

| Spring Kafka | MyKafka | Notes |
|---|---|---|
| `DefaultErrorHandler` | `MyKafkaErrorHandler` | Builder-based API |
| `FixedBackOff` | `.backoff(Duration, maxRetries)` | Part of builder |
| `ExponentialBackOff` | `.exponentialBackoff(initial, multiplier, max, maxRetries)` | Part of builder |
| `DeadLetterPublishingRecoverer` | `.deadLetterStream(streamName)` | First-class DLS support |
| `SeekToCurrentErrorHandler` | *(default behavior)* | MyKafka does this by default |
| `RetryTemplate` | *(not compatible)* | Use MyKafka error handler's built-in retry |

---

## Callback Interfaces

| Kafka | MyKafka | Notes |
|---|---|---|
| `Callback` (producer callback) | `PublishCallback` | `onCompletion(PublishResult, Exception)` |
| `ConsumerRebalanceListener` | `ReassignmentCallback` | Different method names (see below) |

### ReassignmentCallback Methods

| Kafka `ConsumerRebalanceListener` | MyKafka `ReassignmentCallback` |
|---|---|
| `onPartitionsAssigned(Collection<TopicPartition>)` | `onPartitionsAssigned(Collection<StreamPartition>)` |
| `onPartitionsRevoked(Collection<TopicPartition>)` | `onPartitionsRevoked(Collection<StreamPartition>)` |
| `onPartitionsLost(Collection<TopicPartition>)` | `onPartitionsLost(Collection<StreamPartition>)` |

---

## Test Support

| Spring Kafka Test | MyKafka Test | Notes |
|---|---|---|
| `@EmbeddedKafka` | `@EnableMyKafkaTest` | Starts in-memory MyKafka broker |
| `EmbeddedKafkaBroker` | `MyKafkaTestSupport` | Inject and use for stream management |
| `KafkaTestUtils.getRecords()` | `testSupport.read(stream, timeout)` | Different API |
| `KafkaTestUtils.consumerProps()` | *(auto-configured)* | |
| `@EmbeddedKafka(topics=...)` | `testSupport.createStream(name, partitions)` in `@BeforeEach` | Streams created explicitly |
| `embeddedKafka.consumeFromAnEmbeddedTopic()` | *(auto-configured by listener)* | |

---

## Admin API

| Kafka `AdminClient` | MyKafka `MyKafkaAdminClient` |
|---|---|
| `AdminClient.create(props)` | `MyKafkaAdminClient.create(config)` |
| `createTopics(List<NewTopic>)` | `createStream(name, partitions, configs)` |
| `deleteTopics(Collection<String>)` | `deleteStream(name)` |
| `listTopics()` | `listStreams()` |
| `describeTopics(Collection<String>)` | `describeStream(name)` |
| `describeConsumerGroups()` | `describeReaderGroup(groupId)` |
| `listConsumerGroups()` | `listReaderGroups()` |
| `deleteConsumerGroups()` | `deleteReaderGroup(groupId)` |

---

## Method-Level Mapping

### Publisher (was Producer)

| Kafka `KafkaProducer` | MyKafka `MyKafkaPublisher` |
|---|---|
| `send(ProducerRecord)` | `publish(stream, key, value)` or `publish(stream, value)` |
| `send(ProducerRecord, Callback)` | `publishAsync(stream, key, value, PublishCallback)` |
| `flush()` | `flush()` |
| `partitionsFor(topic)` | `partitionsFor(stream)` |
| `close()` | `close()` |
| `close(timeout)` | `close(Duration)` |
| `initTransactions()` | `initTransactions()` |
| `beginTransaction()` | `beginTransaction()` |
| `commitTransaction()` | `commitTransaction()` |
| `abortTransaction()` | `abortTransaction()` |

### Reader (was Consumer)

| Kafka `KafkaConsumer` | MyKafka `MyKafkaReader` |
|---|---|
| `subscribe(topics)` | `attach(streams)` |
| `subscribe(topics, listener)` | `attach(streams, ReassignmentCallback)` |
| `unsubscribe()` | `detach()` |
| `assign(partitions)` | `assign(Collection<StreamPartition>)` |
| `poll(timeout)` | `readBatch(Duration)` |
| *(no equivalent)* | `readNext(Duration)` — convenience for single message |
| `commitSync()` | `commitPositions()` |
| `commitAsync()` | `commitPositionsAsync()` |
| `committed(partitions)` | `committed(Set<StreamPartition>)` |
| `position(partition)` | `position(StreamPartition)` |
| `seek(partition, offset)` | `seek(StreamPartition, position)` |
| `seekToBeginning(partitions)` | `seekToBeginning(Collection<StreamPartition>)` |
| `seekToEnd(partitions)` | `seekToEnd(Collection<StreamPartition>)` |
| `assignment()` | `assignment()` |
| `subscription()` | `subscription()` |
| `pause(partitions)` | `pause(Collection<StreamPartition>)` |
| `resume(partitions)` | `resume(Collection<StreamPartition>)` |
| `paused()` | `paused()` |
| `close()` | `close()` |
| `wakeup()` | `wakeup()` |

### KafkaTemplate → MyKafkaTemplate

| `KafkaTemplate<K,V>` method | `MyKafkaTemplate<K,V>` method |
|---|---|
| `.send(topic, value)` | `.write(stream, value)` |
| `.send(topic, key, value)` | `.write(stream, key, value)` |
| `.send(ProducerRecord)` | `.write(stream, key, value, headers)` |
| `.sendDefault(value)` | `.write(value)` (uses default stream) |
| `.flush()` | `.flush()` |
| `.setDefaultTopic(topic)` | configure `mykafka.template.default-stream` in YAML |

---

## Exception Mapping

| Kafka Exception | MyKafka Exception |
|---|---|
| `org.apache.kafka.common.errors.AuthorizationException` | `com.company.mykafka.exception.AuthenticationException` |
| `org.apache.kafka.common.errors.SerializationException` | `com.company.mykafka.exception.SchemaValidationException` |
| `org.apache.kafka.common.errors.TopicAuthorizationException` | `com.company.mykafka.exception.StreamNotFoundException` |
| `org.apache.kafka.common.errors.UnknownTopicOrPartitionException` | `com.company.mykafka.exception.StreamNotFoundException` |
| `org.apache.kafka.common.errors.RecordTooLargeException` | `com.company.mykafka.exception.MessageTooLargeException` |
| `org.apache.kafka.common.errors.TimeoutException` | `com.company.mykafka.exception.TimeoutException` |
| `org.apache.kafka.common.errors.WakeupException` | `com.company.mykafka.exception.WakeupException` |
| `org.springframework.kafka.support.serializer.DeserializationException` | *(handled automatically by MyKafka reader)* |
