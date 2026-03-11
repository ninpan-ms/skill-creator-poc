# MyKafka Error Handling Guide

**Last Updated:** 2023-11-02
**Owner:** Platform Engineering

> **Note:** This guide covers error handling for MyKafka SDK v2.x. If you're still on v1.x,
> please migrate first. The v1.x error model was... different, and we'd rather not talk about it.

---

## Exception Overview

All MyKafka exceptions extend `MyKafkaException`. Here's a practical guide to what you'll
encounter and how to handle each one.

### AuthenticationException

**When:** Your auth token is invalid, expired, or missing.

```java
try {
    publisher.publish("order-events", key, value);
} catch (AuthenticationException e) {
    // Don't retry with the same token - it won't work
    // Either refresh the token or check your config
    log.error("Auth failed: {}. Check your token.", e.getMessage());
    tokenService.refresh();
}
```

**Common causes:**
- Token expired (tokens rotate quarterly, check with your team lead)
- Wrong token for the environment (dev token used against staging cluster)
- Service account deleted or disabled in auth portal
- Clock skew > 5 minutes between your server and auth service

### SchemaValidationException

**When:** You try to publish a message that doesn't conform to the stream's schema.

```java
try {
    publisher.publish("order-events", key, value);
} catch (SchemaValidationException e) {
    log.error("Schema validation failed: {}", e.getValidationErrors());
    // This is a bug in your code, not a transient error
    // Don't retry - fix the message format
    deadLetterPublisher.publish("order-events-dlq", key, value);
}
```

**Note:** This only happens if the stream has a schema configured AND schema validation
is enabled in your config (it's on by default). You can disable client-side validation
with `.schemaValidation(false)` but server-side validation will still reject bad messages.

### StreamNotFoundException

**When:** The stream you're trying to publish to or read from doesn't exist.

```java
try {
    reader.attach("order-events-v2");
} catch (StreamNotFoundException e) {
    log.error("Stream {} not found. Did you create it?", e.getStreamName());
    // Check the portal: https://mykafka-portal.internal.company.com
}
```

### PublishException

**When:** General publish failure (network issues, node unavailable, etc.).

```java
try {
    publisher.publish("order-events", key, value);
} catch (PublishException e) {
    if (e.isRetriable()) {
        // Retry with backoff
        retryWithBackoff(() -> publisher.publish("order-events", key, value));
    } else {
        // Non-retriable - check the specific cause
        log.error("Non-retriable publish error", e);
        sendToDeadLetter(key, value, e);
    }
}
```

### PositionOutOfRangeException

**When:** You try to read from a position that no longer exists (message was deleted due to
retention policy) or doesn't exist yet.

```java
try {
    reader.seek(partition, specificPosition);
    MessageBatch batch = reader.readBatch(Duration.ofSeconds(1));
} catch (PositionOutOfRangeException e) {
    log.warn("Position {} out of range for {}. Resetting to earliest.",
        e.getPosition(), e.getPartition());
    reader.seekToBeginning(List.of(e.getPartition()));
}
```

### ReaderGroupConflictException

**When:** Something goes wrong with reader group coordination (usually during reassignment).

This is usually transient. The most common cause is two readers with the same client ID in
the same group.

### TransactionException

**When:** A transactional operation fails.

```java
try {
    publisher.beginTransaction();
    publisher.publish("order-events", key, value);
    publisher.commitTransaction();
} catch (TransactionException e) {
    publisher.abortTransaction();
    // Depending on the cause, you may need to create a new publisher instance
    if (e.requiresNewInstance()) {
        publisher.close();
        publisher = new MyKafkaPublisher(config);
        publisher.initTransactions();
    }
}
```

### WakeupException

**When:** Another thread called `reader.wakeup()` to interrupt a blocking `readBatch()`.

This is expected and should be caught as part of your shutdown logic:

```java
try {
    while (running) {
        MessageBatch batch = reader.readBatch(Duration.ofSeconds(1));
        processBatch(batch);
    }
} catch (WakeupException e) {
    // Shutting down, this is expected
    log.info("Reader wakeup received, shutting down");
} finally {
    reader.close();
}
```

---

## Retry Strategies

### Built-in Publisher Retries

The publisher has built-in retry logic for transient errors:

```java
StreamConfig config = StreamConfig.builder()
    .retries(5)              // retry up to 5 times
    .retryBackoffMs(200)     // 200ms between retries
    // ...
    .build();
```

This handles transient network errors, leader elections, etc. You don't need to wrap
every `publish()` call in a retry loop.

### Application-Level Retries

For reader-side processing, you'll want your own retry logic:

```java
public void processWithRetry(StreamMessage message, int maxRetries) {
    int attempts = 0;
    while (attempts < maxRetries) {
        try {
            processMessage(message);
            return;
        } catch (TransientException e) {
            attempts++;
            if (attempts >= maxRetries) {
                sendToDeadLetterStream(message, e);
                return;
            }
            sleep(calculateBackoff(attempts));
        } catch (PermanentException e) {
            // Don't retry permanent failures
            sendToDeadLetterStream(message, e);
            return;
        }
    }
}

private long calculateBackoff(int attempt) {
    // Exponential backoff with jitter
    long baseDelay = 100;
    long maxDelay = 10000;
    long delay = Math.min(baseDelay * (long) Math.pow(2, attempt), maxDelay);
    return delay + ThreadLocalRandom.current().nextLong(delay / 2);
}
```

---

## Dead Letter Streams

Dead Letter Streams (DLS) are streams where you send messages that couldn't be processed
after exhausting retries. As of v2.4.0, MyKafka has built-in DLS support.

### Automatic DLS (v2.4.0+)

```java
ReaderGroupConfig config = ReaderGroupConfig.builder()
    // ...
    .deadLetterStream("order-events-dls")    // enable automatic DLS
    .deadLetterMaxRetries(3)                  // retry 3 times before sending to DLS
    .build();
```

With auto-DLS enabled, if your message handler throws an exception, MyKafka will:
1. Retry up to `deadLetterMaxRetries` times
2. If all retries fail, publish the original message to the DLS
3. Commit the position and move on

### Manual DLS

If you need more control:

```java
// Create a separate publisher for DLS
MyKafkaPublisher dlsPublisher = new MyKafkaPublisher(config);

// In your processing loop
for (StreamMessage msg : batch) {
    try {
        processMessage(msg);
    } catch (Exception e) {
        // Send to DLS with error metadata
        String dlsValue = buildDlsMessage(msg, e);
        dlsPublisher.publish("order-events-dls", msg.key(), dlsValue);
        log.warn("Sent message to DLS: stream={}, partition={}, position={}",
            msg.stream(), msg.partition(), msg.position());
    }
}
```

### DLS Message Format

When using automatic DLS, the message published to the DLS stream includes headers with
metadata about the failure:

| Header | Description |
|---|---|
| `mk-dls-original-stream` | Original stream name |
| `mk-dls-original-partition` | Original partition |
| `mk-dls-original-position` | Original position |
| `mk-dls-error-message` | Exception message |
| `mk-dls-error-class` | Exception class name |
| `mk-dls-retry-count` | Number of retries attempted |
| `mk-dls-timestamp` | Timestamp when sent to DLS |

### DLS Naming Convention

We recommend naming your DLS streams as `{original-stream}-dls`. For example:
- `order-events` → `order-events-dls`
- `user-activity` → `user-activity-dls`

Create the DLS stream with the same number of partitions as the original stream.

<!-- TODO: add section on DLS reprocessing tool (mk-dls-replay). @asingh is building
     this, should be ready by Q2 2024. Track in MYKAFKA-4521 -->

---

## The mk-error-handler Pattern

This is our recommended pattern for robust error handling in MyKafka readers. It was
developed by the Platform Engineering team after seeing the same error handling bugs
across dozens of services.

### The Problem

Most services start with something like this:

```java
while (running) {
    MessageBatch batch = reader.readBatch(Duration.ofSeconds(1));
    for (StreamMessage msg : batch) {
        try {
            process(msg);
        } catch (Exception e) {
            log.error("Failed to process message", e);
            // now what? skip it? retry? die?
        }
    }
}
```

This leads to inconsistent error handling across services, messages silently dropped,
and on-call engineers getting paged at 3am.

### The Solution: MkErrorHandler

```java
import com.company.mykafka.handler.MkErrorHandler;
import com.company.mykafka.handler.ErrorAction;

MkErrorHandler errorHandler = MkErrorHandler.builder()
    .onTransientError(ErrorAction.RETRY, 3)          // retry transient errors 3x
    .onPermanentError(ErrorAction.DEAD_LETTER)        // permanent errors → DLS
    .onUnknownError(ErrorAction.DEAD_LETTER)          // unknown errors → DLS too
    .deadLetterPublisher(dlsPublisher)                 // publisher for DLS
    .deadLetterStream("order-events-dls")
    .metricsEnabled(true)                              // emit error metrics
    .alertOnConsecutiveFailures(10)                     // alert after 10 in a row
    .alertChannel("#order-service-alerts")             // Slack channel for alerts
    .build();

// Use it in your processing loop
while (running) {
    MessageBatch batch = reader.readBatch(Duration.ofSeconds(1));
    for (StreamMessage msg : batch) {
        errorHandler.handle(msg, this::processMessage);
    }
    reader.commitPositions();
}
```

### ErrorAction Options

| Action | Description |
|---|---|
| `RETRY` | Retry the message with exponential backoff |
| `DEAD_LETTER` | Send to dead letter stream |
| `SKIP` | Skip the message (log and continue) |
| `FAIL` | Throw the exception (stop processing) |

### Classifying Errors

`MkErrorHandler` classifies exceptions as transient or permanent:

**Transient (retriable):**
- `java.net.SocketTimeoutException`
- `java.sql.SQLTransientException`
- Any exception annotated with `@Retriable`
- HTTP 429, 502, 503, 504 responses

**Permanent (non-retriable):**
- `NullPointerException`
- `IllegalArgumentException`
- `SchemaValidationException`
- `com.fasterxml.jackson.core.JsonParseException`
- HTTP 400, 404, 422 responses

You can customize the classification:

```java
MkErrorHandler.builder()
    .classifyAsTransient(MyCustomException.class)
    .classifyAsPermanent(SomeOtherException.class)
    // ...
```

### Metrics Emitted by MkErrorHandler

When `metricsEnabled(true)` is set:

| Metric | Type | Description |
|---|---|---|
| `mk.error.handler.processed.total` | counter | Total messages processed |
| `mk.error.handler.success.total` | counter | Successfully processed |
| `mk.error.handler.retry.total` | counter | Messages retried |
| `mk.error.handler.dead_letter.total` | counter | Messages sent to DLS |
| `mk.error.handler.skip.total` | counter | Messages skipped |
| `mk.error.handler.fail.total` | counter | Messages that caused failure |
| `mk.error.handler.consecutive_failures` | gauge | Current consecutive failure count |

These metrics are auto-scraped by Prometheus if you're using the standard service template.
Dashboard: grafana.internal.company.com/d/mykafka-error-handler

---

## Circuit Breaker Integration

<!-- TODO: document the circuit breaker integration with Resilience4j.
     This was added in 2.3.0 but nobody wrote the docs. - @mwilliams 2024-03 -->

For now, see the example in the `mykafka-examples` repo:
https://github.internal.company.com/platform/mykafka-examples/tree/main/circuit-breaker

---

## Best Practices

1. **Always handle `WakeupException`** in your reader loop. It's part of the shutdown flow.

2. **Don't catch `MyKafkaException` broadly** in your processing logic. Catch specific
   exceptions so you can apply the right strategy.

3. **Use the mk-error-handler pattern** for reader-side processing. It saves you from
   reinventing the wheel and gives you free metrics/alerting.

4. **Always have a dead letter stream** for production services. Messages that can't be
   processed need to go somewhere observable, not into the void.

5. **Log the stream, partition, and position** when logging errors. This makes debugging
   much easier:
   ```java
   log.error("Failed to process message: stream={}, partition={}, position={}, error={}",
       msg.stream(), msg.partition(), msg.position(), e.getMessage(), e);
   ```

6. **Set up alerts on your DLS**. A DLS that fills up silently is worse than no DLS at all.
   See the [Monitoring Guide](monitoring.md) for alerting setup.

7. **Test your error handling**. Use the MyKafka test harness to simulate failures:
   ```java
   // In tests
   MockMyKafkaPublisher publisher = new MockMyKafkaPublisher();
   publisher.failOnNext(new PublishException("simulated failure"));
   ```

---

## Troubleshooting

| Symptom | Likely Cause | Fix |
|---|---|---|
| `AuthenticationException` on startup | Bad token or wrong environment | Check token and cluster address |
| Constant reassignment/rebalancing | Processing too slow, session timeout | Increase session timeout or speed up processing |
| Messages going to DLS immediately | Permanent error in processing logic | Check your DLS, read the error headers |
| `PositionOutOfRangeException` | Messages aged out of retention | Seek to earliest, investigate why reader fell behind |
| `TimeoutException` on publish | Cluster overloaded or network issues | Check cluster health, contact SRE |

For issues not covered here, check:
- #mykafka-support on Slack
- https://wiki.internal.company.com/display/PE/MyKafka+Troubleshooting
- https://jira.internal.company.com/projects/MYKAFKA (search existing issues first please!)

---

*This guide was last substantially updated in Nov 2023. If something seems wrong or out of
date, ping @mwilliams or @dchen on Slack.*
