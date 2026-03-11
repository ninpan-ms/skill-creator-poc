# Eval 3: Q&A - Consumer Groups and Dead Letter Topics

## Response

Great questions! Let me cover both.

### Consumer Group Equivalent in MyKafka

Kafka's **Consumer Group** maps to a **Reader Group** in MyKafka. The terminology change reflects MyKafka's broader renaming convention where consumers become "readers" and producers become "publishers."

Here's a quick summary of the key differences:

| Concept | Apache Kafka | MyKafka |
|---|---|---|
| The group itself | Consumer Group | **Reader Group** |
| A member of the group | Consumer | **Reader** |
| Configuration property | `spring.kafka.consumer.group-id` | `mykafka.reader.group-id` |
| Admin API: list groups | `AdminClient.listConsumerGroups()` | `MyKafkaAdminClient.listReaderGroups()` |
| Admin API: describe group | `AdminClient.describeConsumerGroups()` | `MyKafkaAdminClient.describeReaderGroup(groupId)` |
| Admin API: delete group | `AdminClient.deleteConsumerGroups()` | `MyKafkaAdminClient.deleteReaderGroup(groupId)` |

**Naming convention:** MyKafka expects reader groups to follow the pattern `{service-name}-{function}-group`. So if your old Kafka consumer group was called something like `orderServiceConsumerGroup`, you should rename it to something like `order-service-process-orders-group`. Non-standard names will generate warning logs.

In your `application.yml`, configure it like this:

```yaml
mykafka:
  reader:
    group-id: order-service-process-orders-group
```

In annotations, the `groupId` attribute carries over directly:

```java
@MyKafkaListener(stream = "orders.order-service.order-events",
                 groupId = "order-service-process-orders-group")
public void onOrderEvent(MyKafkaRecord<String, OrderEvent> record, Acknowledgment ack) {
    // process
    ack.acknowledge();
}
```

---

### Configuring Dead Letter Topics (Dead Letter Streams) in MyKafka

In Kafka, dead letter topic handling was optional and required setting up a `DeadLetterPublishingRecoverer`. In MyKafka, dead letter handling is a first-class feature, and **all consumers are expected to have a dead letter stream (DLS) configured** per company standards. Not configuring one means failed messages will block the consumer and cause lag to build up.

There are two ways to configure it:

#### Option 1: Via YAML Configuration (simplest)

Add a dead letter stream suffix to your reader config. MyKafka will automatically derive the DLS name by appending the suffix to the source stream name:

```yaml
mykafka:
  reader:
    dead-letter-stream-suffix: ".dls"
```

For example, if your reader is consuming from `orders.order-service.order-events`, failed messages will be routed to `orders.order-service.order-events.dls`.

#### Option 2: Via the Error Handler (more control)

If you need retry logic with backoff before sending to the DLS, use the `MyKafkaErrorHandler` builder:

```java
import com.company.mykafka.spring.error.MyKafkaErrorHandler;

MyKafkaErrorHandler.builder()
    .deadLetterStream("orders.order-service.order-events-dlq")
    .backoff(Duration.ofSeconds(1), 3)  // 1 second delay, 3 retries before DLS
    .build();
```

You can also use exponential backoff:

```java
MyKafkaErrorHandler.builder()
    .deadLetterStream("orders.order-service.order-events-dlq")
    .exponentialBackoff(Duration.ofMillis(500), 2.0, Duration.ofSeconds(10), 5)
    .build();
```

This replaces Kafka's `DefaultErrorHandler` + `DeadLetterPublishingRecoverer` + `FixedBackOff`/`ExponentialBackOff` combination with a single, cleaner builder API.

#### Key Differences from Kafka's Dead Letter Topics

| Kafka | MyKafka |
|---|---|
| Dead letter handling is optional | Expected for all consumers (company standard) |
| Requires `DeadLetterPublishingRecoverer` | Built-in via `.deadLetterStream()` or YAML suffix |
| `DefaultErrorHandler` + `FixedBackOff` | `MyKafkaErrorHandler.builder().backoff(...)` |
| Poison pill handling requires `ErrorHandlingDeserializer` wrapper | Automatic — the MyKafka reader catches deserialization errors and routes them to the DLS internally |

The fact that MyKafka automatically handles deserialization errors (poison pills) is a nice improvement — you no longer need to wrap your deserializers in `ErrorHandlingDeserializer`.

## Skill Sections Referenced

1. **SKILL.md — Key Terminology Mapping** (table mapping Consumer Group → Reader Group, Consumer → Reader, etc.)
2. **SKILL.md — Step 2: Update Configuration** (configuration property mapping for `consumer.group-id` → `reader.group-id`)
3. **SKILL.md — Step 3f: Update Error Handlers** (dead letter stream configuration via `MyKafkaErrorHandler`)
4. **references/api-mapping.md — Admin API** (admin client method mapping for `listConsumerGroups` → `listReaderGroups`, etc.)
5. **references/api-mapping.md — Error Handling** (mapping `DeadLetterPublishingRecoverer` → `.deadLetterStream()`, `DefaultErrorHandler` → `MyKafkaErrorHandler`)
6. **references/config-mapping.md — Reader (Consumer) Properties** (YAML property mapping for `group-id`)
7. **references/pitfalls-and-lessons.md — Consumer group → Reader group naming** (naming convention: `{service-name}-{function}-group`)
8. **references/pitfalls-and-lessons.md — Dead letter stream not configured** (production issue about DLS being expected for all consumers, with YAML suffix config)
9. **references/pitfalls-and-lessons.md — ErrorHandlingDeserializer removal** (automatic poison pill handling in MyKafka)
