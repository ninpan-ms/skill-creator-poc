# MyKafka SDK API Reference

**Version:** 2.4.1
**Package:** `com.company.mykafka`
**Generated:** 2024-10-28

---

## Package Structure

```
com.company.mykafka
  ├── client
  │   ├── MyKafkaPublisher
  │   ├── MyKafkaReader
  │   ├── MyKafkaAdminClient
  │   ├── StreamMessage
  │   ├── MessageBatch
  │   └── PublishResult
  ├── config
  │   ├── StreamConfig
  │   ├── ReaderGroupConfig
  │   ├── StreamConfig.Builder
  │   └── ReaderGroupConfig.Builder
  ├── common
  │   ├── StreamPartition
  │   ├── MessageHeader
  │   ├── CompressionType
  │   ├── IsolationLevel
  │   ├── StartPosition
  │   └── AssignmentStrategy
  ├── callback
  │   ├── ReassignmentCallback
  │   ├── PublishCallback
  │   └── TokenProvider
  ├── exception
  │   ├── MyKafkaException
  │   ├── AuthenticationException
  │   ├── SchemaValidationException
  │   ├── StreamNotFoundException
  │   ├── PublishException
  │   ├── ReadException
  │   ├── PositionOutOfRangeException
  │   ├── ReaderGroupConflictException
  │   └── TransactionException
  └── serialization
      ├── Serializer<T>
      ├── Deserializer<T>
      ├── StringSerializer
      ├── StringDeserializer
      ├── ByteArraySerializer
      ├── ByteArrayDeserializer
      ├── JsonSerializer<T>
      ├── JsonDeserializer<T>
      ├── AvroSerializer<T>
      └── AvroDeserializer<T>
```

---

## com.company.mykafka.client.MyKafkaPublisher

Thread-safe publisher for sending messages to MyKafka streams.

### Constructors

| Constructor | Description |
|---|---|
| `MyKafkaPublisher(StreamConfig config)` | Creates a new publisher with the given configuration. |
| `MyKafkaPublisher(Properties props)` | **@Deprecated** Creates a publisher from v1.x properties. Will be removed in v3.0. |

### Methods

| Method | Returns | Description |
|---|---|---|
| `publish(String stream, String value)` | `PublishResult` | Publishes a message with no key to the specified stream. Blocks until acknowledged. |
| `publish(String stream, String key, String value)` | `PublishResult` | Publishes a keyed message to the specified stream. Blocks until acknowledged. |
| `publish(String stream, String key, String value, Iterable<MessageHeader> headers)` | `PublishResult` | Publishes a keyed message with custom headers. |
| `publishAsync(String stream, String value)` | `CompletableFuture<PublishResult>` | Asynchronous publish with no key. |
| `publishAsync(String stream, String key, String value)` | `CompletableFuture<PublishResult>` | Asynchronous keyed publish. |
| `publishAsync(String stream, String key, String value, Iterable<MessageHeader> headers)` | `CompletableFuture<PublishResult>` | Asynchronous keyed publish with headers. |
| `publishAsync(String stream, String key, String value, PublishCallback callback)` | `void` | Asynchronous publish with callback. The callback is invoked when the publish is acknowledged or fails. |
| `initTransactions()` | `void` | Initializes the transactional publisher. Must be called before `beginTransaction()`. Requires `transactionalId` in config. |
| `beginTransaction()` | `void` | Begins a new transaction. |
| `commitTransaction()` | `void` | Commits the current transaction. |
| `abortTransaction()` | `void` | Aborts the current transaction. All messages in the transaction are discarded. |
| `flush()` | `void` | Flushes all buffered messages. Blocks until all pending publishes are complete. |
| `partitionsFor(String stream)` | `List<StreamPartition>` | Returns the partition metadata for the given stream. |
| `metrics()` | `Map<String, Metric>` | Returns a map of client metrics. |
| `close()` | `void` | Closes the publisher, flushing any pending messages. Blocks up to 30 seconds. |
| `close(Duration timeout)` | `void` | Closes the publisher with a specified timeout. |

### Usage Example

```java
StreamConfig config = StreamConfig.builder()
    .clusterAddress("mykafka-prod.internal.company.com:9100")
    .authToken("token")
    .build();

try (MyKafkaPublisher publisher = new MyKafkaPublisher(config)) {
    PublishResult result = publisher.publish("order-events", orderId, orderJson);
    log.info("Published to partition {} at position {}",
        result.partition(), result.position());
}
```

---

## com.company.mykafka.client.MyKafkaReader

Reads messages from MyKafka streams as part of a reader group. **Not thread-safe** - each
thread must have its own `MyKafkaReader` instance.

### Constructors

| Constructor | Description |
|---|---|
| `MyKafkaReader(ReaderGroupConfig config)` | Creates a new reader with the given configuration. |
| `MyKafkaReader(Properties props)` | **@Deprecated** Creates a reader from v1.x properties. Will be removed in v3.0. |

### Methods

| Method | Returns | Description |
|---|---|---|
| `attach(String... streams)` | `void` | Attaches to one or more streams for reading. Triggers a reader group reassignment. Equivalent to Kafka's `subscribe()`. |
| `attach(Collection<String> streams)` | `void` | Attaches to a collection of streams. |
| `attach(Collection<String> streams, ReassignmentCallback callback)` | `void` | Attaches with a reassignment callback. |
| `detach()` | `void` | Detaches from all streams. |
| `assign(Collection<StreamPartition> partitions)` | `void` | Manually assigns specific partitions (bypasses reader group coordination). |
| `readBatch(Duration timeout)` | `MessageBatch` | Reads a batch of messages. Blocks up to `timeout` if no messages are available. Returns an empty `MessageBatch` on timeout. |
| `readNext(Duration timeout)` | `StreamMessage` | Reads a single message. Returns `null` on timeout. Convenience wrapper around `readBatch()`. |
| `commitPositions()` | `void` | Synchronously commits the current positions for all assigned partitions. |
| `commitPositions(Map<StreamPartition, Long> positions)` | `void` | Commits specific positions for specific partitions. |
| `commitPositionsAsync()` | `void` | Asynchronously commits current positions. |
| `committed(Set<StreamPartition> partitions)` | `Map<StreamPartition, Long>` | Returns the last committed positions for the given partitions. |
| `position(StreamPartition partition)` | `long` | Returns the current position (next message to be read) for the given partition. |
| `seek(StreamPartition partition, long position)` | `void` | Overrides the read position for a partition. The next `readBatch()` call will start from this position. |
| `seekToBeginning(Collection<StreamPartition> partitions)` | `void` | Seeks to the beginning of the given partitions. |
| `seekToEnd(Collection<StreamPartition> partitions)` | `void` | Seeks to the end of the given partitions. |
| `assignment()` | `Set<StreamPartition>` | Returns the set of partitions currently assigned to this reader. |
| `subscription()` | `Set<String>` | Returns the set of streams this reader is attached to. |
| `pause(Collection<StreamPartition> partitions)` | `void` | Pauses reading from the given partitions. Messages will not be returned by `readBatch()`. |
| `resume(Collection<StreamPartition> partitions)` | `void` | Resumes reading from paused partitions. |
| `paused()` | `Set<StreamPartition>` | Returns the set of paused partitions. |
| `metrics()` | `Map<String, Metric>` | Returns a map of client metrics. |
| `close()` | `void` | Closes the reader, committing positions if auto-commit is enabled. |
| `close(Duration timeout)` | `void` | Closes the reader with a specified timeout. |
| `wakeup()` | `void` | Thread-safe method to interrupt a blocking `readBatch()` call. Causes `readBatch()` to throw `WakeupException`. |

### Usage Example

```java
ReaderGroupConfig config = ReaderGroupConfig.builder()
    .clusterAddress("mykafka-prod.internal.company.com:9100")
    .authToken("token")
    .groupId("order-processor")
    .enableAutoCommit(false)
    .build();

try (MyKafkaReader reader = new MyKafkaReader(config)) {
    reader.attach("order-events");

    while (running) {
        MessageBatch batch = reader.readBatch(Duration.ofSeconds(1));
        for (StreamMessage msg : batch) {
            processMessage(msg);
        }
        reader.commitPositions();
    }
}
```

---

## com.company.mykafka.client.StreamMessage

Represents a single message read from a stream. Immutable.

### Methods

| Method | Returns | Description |
|---|---|---|
| `stream()` | `String` | The stream name this message was read from. |
| `partition()` | `int` | The partition number. |
| `position()` | `long` | The position of this message within the partition. |
| `timestamp()` | `long` | The timestamp of the message (epoch millis). |
| `timestampType()` | `TimestampType` | The timestamp type: CREATE_TIME or INGEST_TIME. |
| `key()` | `String` | The message key, or `null` if not set. |
| `value()` | `String` | The message value. |
| `headers()` | `List<MessageHeader>` | The message headers. |
| `leaderEpoch()` | `Optional<Integer>` | The leader epoch, if available. |

---

## com.company.mykafka.client.MessageBatch

A batch of `StreamMessage` objects returned by `readBatch()`. Implements `Iterable<StreamMessage>`.

### Methods

| Method | Returns | Description |
|---|---|---|
| `count()` | `int` | The total number of messages in the batch. |
| `isEmpty()` | `boolean` | Returns `true` if the batch contains no messages. |
| `messages(String stream, int partition)` | `List<StreamMessage>` | Returns messages for a specific stream and partition. |
| `streams()` | `Set<String>` | Returns the set of streams represented in this batch. |
| `partitions()` | `Set<StreamPartition>` | Returns the set of stream partitions represented in this batch. |
| `iterator()` | `Iterator<StreamMessage>` | Returns an iterator over all messages. |

---

## com.company.mykafka.client.PublishResult

Metadata returned after a successful publish. Immutable.

### Methods

| Method | Returns | Description |
|---|---|---|
| `stream()` | `String` | The stream the message was published to. |
| `partition()` | `int` | The partition the message was written to. |
| `position()` | `long` | The position assigned to the message. |
| `timestamp()` | `long` | The timestamp assigned to the message (epoch millis). |
| `serializedKeySize()` | `int` | The size of the serialized key in bytes. |
| `serializedValueSize()` | `int` | The size of the serialized value in bytes. |

---

## com.company.mykafka.common.StreamPartition

Represents a specific partition of a stream.

### Constructors

| Constructor | Description |
|---|---|
| `StreamPartition(String stream, int partition)` | Creates a StreamPartition for the given stream and partition number. |

### Methods

| Method | Returns | Description |
|---|---|---|
| `stream()` | `String` | The stream name. |
| `partition()` | `int` | The partition number. |
| `equals(Object)` | `boolean` | Equality based on stream name and partition number. |
| `hashCode()` | `int` | Hash based on stream name and partition number. |
| `toString()` | `String` | Returns `"stream-name:partition"` format. |

---

## com.company.mykafka.callback.ReassignmentCallback

Callback interface for partition reassignment events. Implement this to perform actions
when partitions are assigned to or revoked from a reader.

### Methods

| Method | Returns | Description |
|---|---|---|
| `onPartitionsAssigned(Collection<StreamPartition> partitions)` | `void` | Called after partitions are assigned to this reader. |
| `onPartitionsRevoked(Collection<StreamPartition> partitions)` | `void` | Called before partitions are revoked from this reader. This is your last chance to commit positions for these partitions. |
| `onPartitionsLost(Collection<StreamPartition> partitions)` | `void` | Called when partitions are lost (e.g., due to session timeout). Unlike `onPartitionsRevoked`, the partitions may already be assigned to another reader. |

### Example

```java
ReassignmentCallback callback = new ReassignmentCallback() {
    @Override
    public void onPartitionsAssigned(Collection<StreamPartition> partitions) {
        log.info("Assigned partitions: {}", partitions);
    }

    @Override
    public void onPartitionsRevoked(Collection<StreamPartition> partitions) {
        log.info("Revoking partitions, committing positions...");
        reader.commitPositions();
    }

    @Override
    public void onPartitionsLost(Collection<StreamPartition> partitions) {
        log.warn("Lost partitions: {}", partitions);
    }
};

reader.attach(List.of("order-events"), callback);
```

---

## com.company.mykafka.callback.PublishCallback

Functional interface for asynchronous publish completion.

### Methods

| Method | Returns | Description |
|---|---|---|
| `onCompletion(PublishResult result, Exception exception)` | `void` | Called when the publish completes. On success, `result` is non-null and `exception` is null. On failure, `result` is null and `exception` is non-null. |

---

## com.company.mykafka.callback.TokenProvider

Functional interface for dynamic authentication token provision.

### Methods

| Method | Returns | Description |
|---|---|---|
| `getToken()` | `String` | Returns a valid authentication token. Called by the client when a new token is needed. |

---

## com.company.mykafka.common.MessageHeader

Represents a key-value header attached to a message.

### Constructors

| Constructor | Description |
|---|---|
| `MessageHeader(String key, byte[] value)` | Creates a header with the given key and value. |

### Methods

| Method | Returns | Description |
|---|---|---|
| `key()` | `String` | The header key. |
| `value()` | `byte[]` | The header value. |

---

## com.company.mykafka.config.StreamConfig

Configuration for `MyKafkaPublisher`. Created via `StreamConfig.builder()`.

See [Configuration Guide](configuration-guide.md) for detailed documentation of all
configuration options.

---

## com.company.mykafka.config.ReaderGroupConfig

Configuration for `MyKafkaReader`. Created via `ReaderGroupConfig.builder()`.
Extends `StreamConfig` with reader-specific settings.

See [Configuration Guide](configuration-guide.md) for detailed documentation of all
configuration options.

---

## com.company.mykafka.client.MyKafkaAdminClient

Administrative client for managing streams and reader groups.

### Static Factory

| Method | Returns | Description |
|---|---|---|
| `MyKafkaAdminClient.create(StreamConfig config)` | `MyKafkaAdminClient` | Creates a new admin client. |

### Methods

| Method | Returns | Description |
|---|---|---|
| `createStream(String name, int partitions, Map<String, String> configs)` | `CompletableFuture<Void>` | Creates a new stream. |
| `deleteStream(String name)` | `CompletableFuture<Void>` | Deletes a stream. |
| `listStreams()` | `CompletableFuture<Set<String>>` | Lists all stream names. |
| `describeStream(String name)` | `CompletableFuture<StreamDescription>` | Returns metadata for a stream. |
| `describeReaderGroup(String groupId)` | `CompletableFuture<ReaderGroupDescription>` | Returns metadata for a reader group. |
| `listReaderGroups()` | `CompletableFuture<Set<String>>` | Lists all reader group IDs. |
| `deleteReaderGroup(String groupId)` | `CompletableFuture<Void>` | Deletes a reader group and its committed positions. |
| `alterStreamConfig(String name, Map<String, String> configs)` | `CompletableFuture<Void>` | Updates configuration for an existing stream. |
| `close()` | `void` | Closes the admin client. |

---

## Enums

### com.company.mykafka.common.CompressionType

| Value | Description |
|---|---|
| `NONE` | No compression. |
| `GZIP` | GZIP compression. Best compression ratio, higher CPU. |
| `SNAPPY` | Snappy compression. Balanced. |
| `LZ4` | LZ4 compression. Fast, recommended for production. |

### com.company.mykafka.common.StartPosition

| Value | Description |
|---|---|
| `EARLIEST` | Start reading from the earliest available message. |
| `LATEST` | Start reading from the latest message (new messages only). Default. |

### com.company.mykafka.common.AssignmentStrategy

| Value | Description |
|---|---|
| `RANGE` | Assigns partitions in ranges to readers. |
| `ROUND_ROBIN` | Distributes partitions evenly across readers. |
| `COOPERATIVE_STICKY` | Cooperative rebalancing with sticky assignment. Minimizes partition movement. Default and recommended. |

### com.company.mykafka.common.IsolationLevel

| Value | Description |
|---|---|
| `READ_COMMITTED` | Only read committed messages (for transactional streams). Default. |
| `READ_UNCOMMITTED` | Read all messages, including uncommitted ones. |

---

## Serialization Interfaces

### com.company.mykafka.serialization.Serializer\<T\>

| Method | Returns | Description |
|---|---|---|
| `serialize(String stream, T data)` | `byte[]` | Serializes the data to bytes. |
| `close()` | `void` | Closes the serializer. |

### com.company.mykafka.serialization.Deserializer\<T\>

| Method | Returns | Description |
|---|---|---|
| `deserialize(String stream, byte[] data)` | `T` | Deserializes bytes to an object. |
| `close()` | `void` | Closes the deserializer. |

---

## Exception Hierarchy

```
MyKafkaException (base)
├── AuthenticationException          - Token invalid, expired, or missing
├── SchemaValidationException        - Message doesn't match stream schema
├── StreamNotFoundException          - Stream doesn't exist
├── PublishException                 - General publish failure
│   └── MessageTooLargeException     - Message exceeds max request size
├── ReadException                    - General read failure
│   └── PositionOutOfRangeException  - Requested position doesn't exist
├── ReaderGroupConflictException     - Reader group coordination failure
├── TransactionException             - Transaction operation failure
├── WakeupException                  - Thrown when wakeup() interrupts readBatch()
└── TimeoutException                 - Operation timed out
```

See [Error Handling Guide](error-handling.md) for detailed exception handling strategies.

---

*Full Javadoc is available at https://nexus.internal.company.com/mykafka-client/2.4.1/javadoc/*
