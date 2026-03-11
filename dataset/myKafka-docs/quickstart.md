# MyKafka Quick Start Guide

**Last Updated:** 2024-08-22
**Author:** @jpark (Platform Engineering)

---

Hey! This guide will get you up and running with MyKafka in about 15 minutes. If you've
used Kafka before, a lot of this will feel familiar - we just have different names for things
(see the [overview](overview.md) for the full mapping).

## Prerequisites

- Java 11+ (we recommend 17, that's what we test against)
- Maven or Gradle
- VPN connected (you need internal network access)
- A service account token (get one at https://auth-portal.internal.company.com/service-accounts)
  - If you're just playing around in dev, you can use the shared dev token: `mk-dev-shared-token-2024`
    (this rotates quarterly, check #mykafka-support if it stops working)

## Add the Dependency

### Maven

```xml
<dependency>
    <groupId>com.company.mykafka</groupId>
    <artifactId>mykafka-client</artifactId>
    <version>2.4.1</version>
</dependency>
```

### Gradle

```groovy
implementation 'com.company.mykafka:mykafka-client:2.4.1'
```

Make sure you have our internal Maven repo configured in your `settings.xml` or `build.gradle`:

```xml
<!-- settings.xml -->
<repository>
    <id>company-internal</id>
    <url>https://nexus.internal.company.com/repository/maven-releases/</url>
</repository>
```

> **Note:** If you're using Spring Boot, you probably want the `mykafka-spring-boot-starter`
> instead. See the [Spring Boot Integration](spring-boot-integration.md) guide.

## Publishing Messages

Here's the simplest possible publisher:

```java
import com.company.mykafka.client.MyKafkaPublisher;
import com.company.mykafka.client.PublishResult;
import com.company.mykafka.config.StreamConfig;

public class SimplePublisher {

    public static void main(String[] args) {
        // Build the config
        StreamConfig config = StreamConfig.builder()
            .clusterAddress("mykafka-dev.internal.company.com:9100")
            .authToken("mk-dev-shared-token-2024")
            .build();

        // Create publisher (reuse this! it's thread-safe)
        MyKafkaPublisher publisher = new MyKafkaPublisher(config);

        // Publish a message
        PublishResult result = publisher.publish("my-first-stream", "hello world");

        System.out.println("Published to partition " + result.partition()
            + " at position " + result.position());

        // Always close when done
        publisher.close();
    }
}
```

### Publishing with a key

If you need messages with the same key to go to the same partition (very common for
event sourcing patterns):

```java
// Messages with the same orderId will always go to the same partition
publisher.publish("order-events", orderId, orderJson);
```

### Async publishing

The above examples are synchronous. For better throughput:

```java
import java.util.concurrent.CompletableFuture;

CompletableFuture<PublishResult> future = publisher.publishAsync("order-events", orderId, orderJson);

future.thenAccept(result -> {
    System.out.println("Published at position: " + result.position());
}).exceptionally(ex -> {
    System.err.println("Publish failed: " + ex.getMessage());
    return null;
});
```

## Reading Messages

```java
import com.company.mykafka.client.MyKafkaReader;
import com.company.mykafka.client.StreamMessage;
import com.company.mykafka.client.MessageBatch;
import com.company.mykafka.config.ReaderGroupConfig;

public class SimpleReader {

    public static void main(String[] args) {
        ReaderGroupConfig config = ReaderGroupConfig.builder()
            .clusterAddress("mykafka-dev.internal.company.com:9100")
            .authToken("mk-dev-shared-token-2024")
            .groupId("my-reader-group")
            .build();

        MyKafkaReader reader = new MyKafkaReader(config);

        // Attach to a stream (like Kafka's subscribe())
        reader.attach("my-first-stream");

        // Read messages in a loop
        while (true) {
            MessageBatch batch = reader.readBatch(Duration.ofMillis(1000));

            for (StreamMessage message : batch) {
                System.out.println("Got message: " + message.value()
                    + " from partition " + message.partition()
                    + " at position " + message.position());
            }
        }

        // reader.close();  // don't forget this in real code!
    }
}
```

### Reading a single message

If you prefer one-at-a-time processing:

```java
StreamMessage message = reader.readNext(Duration.ofMillis(1000));
if (message != null) {
    process(message);
}
```

### Manual position management

By default, positions are auto-committed every 5 seconds. If you need more control:

```java
ReaderGroupConfig config = ReaderGroupConfig.builder()
    .clusterAddress("mykafka-dev.internal.company.com:9100")
    .authToken("mk-dev-shared-token-2024")
    .groupId("my-reader-group")
    .enableAutoCommit(false)  // disable auto-commit
    .build();

// ... read messages ...

// Commit after processing
reader.commitPositions();
```

## Creating a Stream

You can create streams through the portal or CLI:

```bash
# Install mk-admin CLI (one-time)
brew tap company/internal
brew install mk-admin

# Create a stream
mk-admin stream create \
    --name my-first-stream \
    --partitions 3 \
    --retention 7d \
    --cluster dev

# List streams
mk-admin stream list --cluster dev
```

Or if you're lazy like me, just go to https://mykafka-portal.internal.company.com and
click "New Stream".

## Common Gotchas

I've seen people hit these over and over so saving you the trouble:

### 1. "Connection refused on port 9092"

We use port **9100**, not Kafka's default 9092. If you're getting connection refused,
double-check you're not accidentally using a vanilla Kafka config somewhere.

### 2. "Reader group keeps rebalancing"

This usually means your `readBatch()` call is taking too long. The default session timeout
is 30 seconds - if your processing takes longer than that between `readBatch()` calls,
MyKafka thinks your reader is dead and triggers a reassignment.

Fix: either speed up processing, increase the session timeout, or (better) process
asynchronously and call `readBatch()` more frequently.

```java
ReaderGroupConfig config = ReaderGroupConfig.builder()
    // ...
    .sessionTimeout(Duration.ofSeconds(60))  // increase from default 30s
    .build();
```

### 3. "AuthenticationException: Token expired"

Tokens expire. If you're using the Spring Boot starter, token refresh is handled for you
automatically. If you're using the raw SDK, you need to either:
- Rotate the token in your config before it expires
- Use `StreamConfig.builder().authTokenProvider(myTokenProvider)` to supply a dynamic
  token provider

### 4. Messages not appearing in order

Messages are only ordered **within a partition**. If you need total ordering, either use
a single partition (not recommended for throughput) or make sure you're keying your
messages correctly so related messages go to the same partition.

### 5. "I published a message but my reader isn't seeing it"

Make sure your reader is attached to the right stream and using a reader group. Also check
that the reader's starting position - new reader groups start from the **latest** position
by default. If you published before the reader started, it won't see those messages.

```java
ReaderGroupConfig config = ReaderGroupConfig.builder()
    // ...
    .startPosition(StartPosition.EARLIEST)  // read from beginning
    .build();
```

### 6. Don't create a new publisher/reader for every message

I've actually seen people do this. `MyKafkaPublisher` and `MyKafkaReader` are expensive
to create (they establish connections, do auth handshakes, etc). Create them once, reuse
them. Publisher is thread-safe. Reader is NOT thread-safe (one per thread).

---

## What's Next?

- [Configuration Guide](configuration-guide.md) - all the knobs you can turn
- [Spring Boot Integration](spring-boot-integration.md) - if you're using Spring Boot (you probably are)
- [Error Handling](error-handling.md) - because things will go wrong
- [Monitoring](monitoring.md) - know when things go wrong

*Something broken? Ping #mykafka-support on Slack. We're pretty responsive during business
hours (US Pacific).*
