# Eval 2: Gradle Multi-Topic + Auto-Commit Migration

## Before (Original Files)

### build.gradle
```groovy
plugins {
    id 'java'
    id 'org.springframework.boot' version '3.2.1'
    id 'io.spring.dependency-management' version '1.1.4'
}

group = 'com.company.notifications'
version = '1.0.0-SNAPSHOT'

java {
    sourceCompatibility = '17'
}

repositories {
    mavenCentral()
}

dependencies {
    implementation 'org.springframework.boot:spring-boot-starter-web'
    implementation 'org.springframework.kafka:spring-kafka'
    implementation 'com.fasterxml.jackson.core:jackson-databind'

    compileOnly 'org.projectlombok:lombok'
    annotationProcessor 'org.projectlombok:lombok'

    testImplementation 'org.springframework.boot:spring-boot-starter-test'
    testImplementation 'org.springframework.kafka:spring-kafka-test'
}

tasks.named('test') {
    useJUnitPlatform()
}
```

### src/main/java/com/company/notifications/listener/NotificationListener.java
```java
package com.company.notifications.listener;

import com.company.notifications.model.NotificationEvent;
import com.company.notifications.service.NotificationDispatchService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationListener {

    private final NotificationDispatchService dispatchService;

    @KafkaListener(topics = {"user-notifications", "system-alerts"},
                   groupId = "notification-service-group")
    public void onNotification(ConsumerRecord<String, NotificationEvent> record) {
        log.info("Received notification from topic={}, partition={}, offset={}, key={}",
                record.topic(), record.partition(), record.offset(), record.key());

        NotificationEvent event = record.value();

        try {
            dispatchService.dispatch(event);
            log.info("Successfully dispatched notification: {}", event.getId());
        } catch (Exception e) {
            log.error("Failed to process notification from topic={}, offset={}: {}",
                    record.topic(), record.offset(), e.getMessage(), e);
        }
    }
}
```

### src/main/resources/application.yml
```yaml
spring:
  application:
    name: notification-service
  kafka:
    bootstrap-servers: kafka-dev.internal.company.com:9092
    consumer:
      group-id: notification-service-group
      auto-offset-reset: earliest
      enable-auto-commit: true
      auto-commit-interval: 5000
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "com.company.notifications.model"
        max.poll.records: 50
        session.timeout.ms: 30000
    listener:
      concurrency: 3

management:
  health:
    kafka:
      enabled: true
```

### src/test/java/com/company/notifications/listener/NotificationListenerTest.java
```java
package com.company.notifications.listener;

import com.company.notifications.model.NotificationEvent;
import com.company.notifications.service.NotificationDispatchService;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.verify;

@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"user-notifications", "system-alerts"},
               brokerProperties = {"listeners=PLAINTEXT://localhost:0"})
@ActiveProfiles("test")
class NotificationListenerTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @MockBean
    private NotificationDispatchService dispatchService;

    @Test
    void shouldConsumeUserNotification() {
        Map<String, Object> producerProps = KafkaTestUtils.producerProps(embeddedKafkaBroker);
        DefaultKafkaProducerFactory<String, NotificationEvent> producerFactory =
                new DefaultKafkaProducerFactory<>(producerProps, new StringSerializer(),
                        new JsonSerializer<>());
        KafkaTemplate<String, NotificationEvent> kafkaTemplate = new KafkaTemplate<>(producerFactory);

        NotificationEvent event = new NotificationEvent(
                UUID.randomUUID().toString(), "user-123", "Welcome!", "EMAIL");

        kafkaTemplate.send(new ProducerRecord<>("user-notifications", event.getId(), event));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                verify(dispatchService, atLeastOnce()).dispatch(any(NotificationEvent.class)));
    }

    @Test
    void shouldConsumeSystemAlert() {
        Map<String, Object> producerProps = KafkaTestUtils.producerProps(embeddedKafkaBroker);
        DefaultKafkaProducerFactory<String, NotificationEvent> producerFactory =
                new DefaultKafkaProducerFactory<>(producerProps, new StringSerializer(),
                        new JsonSerializer<>());
        KafkaTemplate<String, NotificationEvent> kafkaTemplate = new KafkaTemplate<>(producerFactory);

        NotificationEvent alert = new NotificationEvent(
                UUID.randomUUID().toString(), "system", "Server CPU > 90%", "SLACK");

        kafkaTemplate.send(new ProducerRecord<>("system-alerts", alert.getId(), alert));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                verify(dispatchService, atLeastOnce()).dispatch(any(NotificationEvent.class)));
    }
}
```

### src/test/resources/application-test.yml
```yaml
spring:
  kafka:
    bootstrap-servers: ${spring.embedded.kafka.brokers}
    consumer:
      auto-offset-reset: earliest
      enable-auto-commit: true
```

---

## After (Migrated Files)

### build.gradle
```groovy
plugins {
    id 'java'
    id 'org.springframework.boot' version '3.2.1'
    id 'io.spring.dependency-management' version '1.1.4'
}

group = 'com.company.notifications'
version = '1.0.0-SNAPSHOT'

java {
    sourceCompatibility = '17'
}

repositories {
    mavenCentral()
    maven {
        url 'https://nexus.internal.company.com/repository/maven-releases/'
    }
}

dependencies {
    implementation 'org.springframework.boot:spring-boot-starter-web'
    implementation 'com.company.platform:mykafka-spring-boot-starter:2.4.1'
    implementation 'com.fasterxml.jackson.core:jackson-databind'

    compileOnly 'org.projectlombok:lombok'
    annotationProcessor 'org.projectlombok:lombok'

    testImplementation 'org.springframework.boot:spring-boot-starter-test'
    testImplementation 'com.company.platform:mykafka-spring-boot-starter-test:2.4.1'
}

tasks.named('test') {
    useJUnitPlatform()
}
```

### src/main/java/com/company/notifications/listener/NotificationListener.java
```java
package com.company.notifications.listener;

import com.company.notifications.model.NotificationEvent;
import com.company.notifications.service.NotificationDispatchService;
import com.company.mykafka.spring.annotation.MyKafkaListener;
import com.company.mykafka.spring.support.MyKafkaRecord;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationListener {

    private final NotificationDispatchService dispatchService;

    @MyKafkaListener(stream = "notifications.notification-service.user-notifications",
                     groupId = "notification-service-group")
    public void onUserNotification(MyKafkaRecord<String, NotificationEvent> record) {
        log.info("Received notification from stream={}, partition={}, position={}, key={}",
                record.stream(), record.partition(), record.position(), record.key());

        NotificationEvent event = record.value();

        try {
            dispatchService.dispatch(event);
            log.info("Successfully dispatched user notification: {}", event.getId());
        } catch (Exception e) {
            log.error("Failed to process notification from stream={}, position={}: {}",
                    record.stream(), record.position(), e.getMessage(), e);
        }
    }

    @MyKafkaListener(stream = "notifications.notification-service.system-alerts",
                     groupId = "notification-service-group")
    public void onSystemAlert(MyKafkaRecord<String, NotificationEvent> record) {
        log.info("Received system alert from stream={}, partition={}, position={}, key={}",
                record.stream(), record.partition(), record.position(), record.key());

        NotificationEvent event = record.value();

        try {
            dispatchService.dispatch(event);
            log.info("Successfully dispatched system alert: {}", event.getId());
        } catch (Exception e) {
            log.error("Failed to process system alert from stream={}, position={}: {}",
                    record.stream(), record.position(), e.getMessage(), e);
        }
    }
}
```

### src/main/resources/application.yml
```yaml
spring:
  application:
    name: notification-service

mykafka:
  endpoint: ${MYKAFKA_ENDPOINT:mykafka-dev.internal.company.com:9478}
  namespace: ${MYKAFKA_NAMESPACE:dev-shared}
  client-id: ${spring.application.name}

  auth:
    enabled: ${MYKAFKA_AUTH_ENABLED:false}
    service-account-id: ${MYKAFKA_SERVICE_ACCOUNT_ID:svc-notification-service}
    service-account-secret: ${MYKAFKA_SERVICE_ACCOUNT_SECRET:}
    token-endpoint: https://iam.internal.company.com/oauth2/token

  reader:
    group-id: notification-service-group
    initial-position: earliest
    auto-acknowledge: true
    auto-acknowledge-interval-ms: 5000
    max-batch-size: 50
    session-timeout-ms: 30000
    heartbeat-interval-ms: 10000
    key-deserializer: string
    value-deserializer: json
    json:
      trusted-packages: "com.company.notifications.model"

  listener:
    concurrency: 3

management:
  health:
    mykafka:
      enabled: true
```

### src/test/java/com/company/notifications/listener/NotificationListenerTest.java
```java
package com.company.notifications.listener;

import com.company.notifications.model.NotificationEvent;
import com.company.notifications.service.NotificationDispatchService;
import com.company.mykafka.spring.test.EnableMyKafkaTest;
import com.company.mykafka.spring.test.MyKafkaTestSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;

import java.time.Duration;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.verify;

@SpringBootTest
@EnableMyKafkaTest
class NotificationListenerTest {

    @Autowired
    private MyKafkaTestSupport testSupport;

    @MockBean
    private NotificationDispatchService dispatchService;

    @BeforeEach
    void setUp() {
        testSupport.createStream("notifications.notification-service.user-notifications", 1);
        testSupport.createStream("notifications.notification-service.system-alerts", 1);
    }

    @Test
    void shouldConsumeUserNotification() {
        NotificationEvent event = new NotificationEvent(
                UUID.randomUUID().toString(), "user-123", "Welcome!", "EMAIL");

        testSupport.write("notifications.notification-service.user-notifications",
                event.getId(), event);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                verify(dispatchService, atLeastOnce()).dispatch(any(NotificationEvent.class)));
    }

    @Test
    void shouldConsumeSystemAlert() {
        NotificationEvent alert = new NotificationEvent(
                UUID.randomUUID().toString(), "system", "Server CPU > 90%", "SLACK");

        testSupport.write("notifications.notification-service.system-alerts",
                alert.getId(), alert);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                verify(dispatchService, atLeastOnce()).dispatch(any(NotificationEvent.class)));
    }
}
```

### src/test/resources/application-test.yml
```yaml
mykafka:
  endpoint: localhost:0
  namespace: test
  auth:
    enabled: false
  reader:
    initial-position: earliest
    auto-acknowledge: true
```

---

## Key Migration Decisions

### 1. Multi-Topic Listener Split into Two Separate @MyKafkaListener Methods

The original `@KafkaListener(topics = {"user-notifications", "system-alerts"})` consumed from both topics in a single method. MyKafka's `@MyKafkaListener` only supports a single `stream` attribute per annotation, so this had to be split into two methods:

- `onUserNotification(...)` listening to `notifications.notification-service.user-notifications`
- `onSystemAlert(...)` listening to `notifications.notification-service.system-alerts`

Both methods share the same `groupId = "notification-service-group"` to maintain the same reader group semantics. The processing logic is duplicated into each method. An alternative design would be to extract the common processing into a private helper method and have both listeners delegate to it, but since the original method body was small and the two streams may diverge in handling over time, keeping them separate is the cleaner approach.

**Stream naming:** The old Kafka topic names `user-notifications` and `system-alerts` contained underscores in neither case, so no underscore-to-hyphen conversion was needed. However, they did not follow the required `{domain}.{entity}.{event-type}` naming convention, so they were mapped to:
- `user-notifications` -> `notifications.notification-service.user-notifications`
- `system-alerts` -> `notifications.notification-service.system-alerts`

The `notifications` domain was chosen as the logical domain for this service.

### 2. Auto-Commit Handling: Explicitly Set `auto-acknowledge: true`

This was a **critical** migration decision. The original service had `enable-auto-commit: true` and the listener method never called `ack.acknowledge()` — it relied entirely on Kafka's automatic offset commit.

MyKafka **flips the default**: `auto-acknowledge` defaults to `false`. If we had not explicitly set `auto-acknowledge: true`, every message would have been redelivered endlessly because the positions would never be committed.

We had two options:
1. **Set `auto-acknowledge: true`** to preserve existing behavior (chosen)
2. Add explicit `Acknowledgment` parameter and `ack.acknowledge()` calls to each listener method

Option 1 was chosen because:
- It's the smallest behavioral change and preserves the original service's semantics exactly
- The original code was designed for fire-and-forget consumption with at-least-once delivery
- Adding manual acknowledgment would change the delivery semantics and require careful error-handling review
- The `auto-acknowledge-interval-ms: 5000` was carried over from the original `auto-commit-interval: 5000` to maintain the same commit frequency

### 3. ConsumerRecord -> MyKafkaRecord and Terminology Updates

All references to Kafka-specific concepts in the code were updated:
- `ConsumerRecord<K,V>` -> `MyKafkaRecord<K,V>` with different import
- `record.topic()` -> `record.stream()` in log statements
- `record.offset()` -> `record.position()` in log statements
- Log message strings updated: "topic" -> "stream", "offset" -> "position"
- All `org.apache.kafka.*` and `org.springframework.kafka.*` imports removed

### 4. Configuration Translation

Key configuration mappings applied:
| Original (`spring.kafka.*`) | Migrated (`mykafka.*`) |
|---|---|
| `bootstrap-servers: kafka-dev....:9092` | `endpoint: mykafka-dev....:9478` (port changed!) |
| *(none)* | `namespace: dev-shared` (new, required) |
| *(none)* | `auth.*` section (new, required for staging/prod) |
| `consumer.enable-auto-commit: true` | `reader.auto-acknowledge: true` |
| `consumer.auto-commit-interval: 5000` | `reader.auto-acknowledge-interval-ms: 5000` |
| `consumer.auto-offset-reset: earliest` | `reader.initial-position: earliest` |
| `consumer.properties.max.poll.records: 50` | `reader.max-batch-size: 50` |
| `consumer.properties.session.timeout.ms: 30000` | `reader.session-timeout-ms: 30000` |
| `consumer.key-deserializer: ...StringDeserializer` | `reader.key-deserializer: string` (shorthand) |
| `consumer.value-deserializer: ...JsonDeserializer` | `reader.value-deserializer: json` (shorthand) |
| `consumer.properties.spring.json.trusted.packages` | `reader.json.trusted-packages` |
| `listener.concurrency: 3` | `listener.concurrency: 3` |
| `management.health.kafka.enabled` | `management.health.mykafka.enabled` |

A `heartbeat-interval-ms: 10000` was added (less than 1/3 of `session-timeout-ms: 30000`) as recommended by MyKafka best practices.

### 5. Test Infrastructure Replacement

The test migration involved several coordinated changes:

- **`@EmbeddedKafka`** -> **`@EnableMyKafkaTest`**: The `@EnableMyKafkaTest` annotation starts an in-memory MyKafka broker automatically. Unlike `@EmbeddedKafka`, streams are not declared in the annotation; they must be created explicitly.

- **Stream creation in `@BeforeEach`**: Added `testSupport.createStream(...)` calls for both streams since `@EnableMyKafkaTest` doesn't auto-create them like `@EmbeddedKafka(topics = {...})` did.

- **`EmbeddedKafkaBroker`** -> **`MyKafkaTestSupport`**: The injected test support object changed. `MyKafkaTestSupport` provides `.write()` and `.read()` methods directly, eliminating the need to manually create `ProducerFactory`/`KafkaTemplate` instances in tests.

- **Removed `KafkaTestUtils`**, `DefaultKafkaProducerFactory`, `StringSerializer`, `JsonSerializer`, `ProducerRecord` — all replaced by the single `testSupport.write(stream, key, value)` call.

- **Removed `@ActiveProfiles("test")`** since `@EnableMyKafkaTest` handles the test broker configuration automatically.

- **`application-test.yml`** was rewritten from `spring.kafka.*` to `mykafka.*` properties, with `auth.enabled: false` for the test environment.

### 6. Dependency Changes (Gradle-specific)

- Removed `org.springframework.kafka:spring-kafka` (implementation)
- Removed `org.springframework.kafka:spring-kafka-test` (testImplementation)
- Added `com.company.platform:mykafka-spring-boot-starter:2.4.1` (implementation)
- Added `com.company.platform:mykafka-spring-boot-starter-test:2.4.1` (testImplementation)
- Added the internal Nexus Maven repository (`nexus.internal.company.com`) since the MyKafka artifacts are hosted on the company's internal repository, not Maven Central

It's important that both `spring-kafka` and the MyKafka starter are **never on the classpath simultaneously** as this causes `BeanCreationException` / `NoUniqueBeanDefinitionException` from conflicting auto-configurations.
