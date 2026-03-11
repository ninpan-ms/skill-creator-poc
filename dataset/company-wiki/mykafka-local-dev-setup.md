# MyKafka Local Development Setup

**Author:** Platform Engineering Team
**Last updated:** 2024-07-30
**Status:** Living document - things change fast, if something doesn't work check #platform-dev-support

---

So you need to run MyKafka locally for development. You have two options. We'll cover both and let you decide which works better for your situation.

## Option A: MyKafka Local Emulator (Docker)

This runs a lightweight MyKafka-compatible server locally in Docker. It implements most of the MyKafka API surface.

### Prerequisites
- Docker Desktop (or Colima/Rancher Desktop, whatever you use)
- Access to our internal Nexus registry (you should already have this if you're on the VPN)

### Setup

Pull the image:
```bash
docker pull nexus.internal.company.com/mykafka-local:latest
```

Run it:
```bash
docker run -d \
  --name mykafka-local \
  -p 9478:9478 \
  -p 9479:9479 \
  -e MYKAFKA_LOCAL_AUTH_DISABLED=true \
  -e MYKAFKA_LOCAL_DEFAULT_SHARDS=4 \
  nexus.internal.company.com/mykafka-local:latest
```

Port 9478 is the main API port. Port 9479 is the admin/management port.

### Configure your application

Point your app at the local instance:
```yaml
# application.yml (Spring Boot)
mykafka:
  endpoint: localhost:9478
  namespace: local
  auth:
    enabled: false
```

Or for non-Spring apps, set environment variables:
```bash
export MYKAFKA_ENDPOINT=localhost:9478
export MYKAFKA_NAMESPACE=local
export MYKAFKA_AUTH_ENABLED=false
```

### Create streams locally

Streams don't auto-create in MyKafka (unlike Kafka topics with auto.create). You need to create them:

```bash
# Using mykafka-tools CLI
mykafka-tools stream create \
  --endpoint localhost:9478 \
  --namespace local \
  --stream my-domain.my-service.my-events \
  --shards 4

# Or use the admin API directly
curl -X POST http://localhost:9479/admin/streams \
  -H "Content-Type: application/json" \
  -d '{
    "name": "my-domain.my-service.my-events",
    "shards": 4,
    "retention": "24h"
  }'
```

### Known Issues with the Emulator

**Read these before filing a bug with the Platform team - we know about them:**

- **Reader group rebalancing is flaky.** Sometimes consumers don't get reassigned after one leaves. Workaround: restart the emulator container. We're working on it ([PLAT-9102](https://jira.internal.company.com/browse/PLAT-9102)).
- **No schema validation.** The emulator doesn't enforce schemas even if you register them. Your messages will serialize fine locally and then fail in staging if your schema is wrong.
- **Timestamp-based seeking doesn't work.** It silently returns the earliest position instead. Fixed in the real MyKafka, just not backported to the emulator yet.
- **Max 50 streams.** The emulator has a hard limit of 50 streams. If you need more... why do you need more locally?
- **No TLS.** The emulator only supports plaintext connections. Make sure your app config can handle both TLS (staging/prod) and plaintext (local) modes.
- **Emulator loses all data on restart.** There's no persistence. If you restart the container, your streams and messages are gone. You can mount a volume to `/data` for persistence but it's not well tested.
- **The `latest` tag is sometimes broken.** If `latest` doesn't work, try a pinned version: `nexus.internal.company.com/mykafka-local:2.4.1-emulator`. Check #mykafka-announcements for the current recommended version.

---

## Option B: Kafka + Compatibility Shim (Recommended by most teams)

This approach runs regular Apache Kafka locally and uses the `mykafka-compat-layer` library to translate MyKafka API calls to Kafka API calls at the client level. Your code uses the MyKafka API, but under the hood it talks to Kafka.

**This is what most teams are using for local dev.** It's more stable than the emulator.

### Prerequisites
- Docker Desktop
- Java 17+ (if using the Java compat layer)

### Docker Compose Setup

Create a `docker-compose.yml` (or add to your existing one):

```yaml
version: '3.8'
services:
  zookeeper:
    image: nexus.internal.company.com/confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: nexus.internal.company.com/confluentinc/cp-kafka:7.5.0
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
      - "29092:29092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
```

```bash
docker-compose up -d
```

### Add the compatibility shim to your project

**Maven:**
```xml
<!-- Add to your pom.xml, but ONLY for local/test profile -->
<dependency>
    <groupId>com.company.platform</groupId>
    <artifactId>mykafka-compat-layer</artifactId>
    <version>1.3.2</version>
    <scope>test</scope>
</dependency>
```

**Gradle:**
```groovy
// build.gradle
testImplementation 'com.company.platform:mykafka-compat-layer:1.3.2'
```

### Configure the shim

In your local/test Spring profile (`application-local.yml`):
```yaml
mykafka:
  mode: compat  # This activates the compatibility shim
  compat:
    kafka-bootstrap-servers: localhost:9092
    topic-prefix: ""  # Set to "" to use stream names directly as topic names
  auth:
    enabled: false
```

Or via environment variables:
```bash
export MYKAFKA_MODE=compat
export MYKAFKA_COMPAT_KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export MYKAFKA_AUTH_ENABLED=false
```

### How the shim maps concepts

| MyKafka Concept | Kafka Equivalent (via shim) |
|----------------|----------------------------|
| Stream | Topic (name mapped directly) |
| Shard | Partition |
| Position | Offset (converted to/from long) |
| Reader Group | Consumer Group |
| Write | Produce |
| Read | Consume |

**Important:** The shim converts MyKafka's opaque position tokens to Kafka offsets by encoding the offset as a base64 string. This means position tokens from the shim will NOT work against real MyKafka, and vice versa. This is fine for local dev but don't try to mix them.

### Limitations of the Shim

- **Stream naming validation is relaxed.** The shim will let you use topic names that would be rejected by real MyKafka. Be careful.
- **MyKafka-specific features not supported:** Schema Catalog integration, exactly-once cross-stream transactions, stream-level ACLs.
- **Headers:** The shim does convert between MyKafka's String->String headers and Kafka's byte[] headers, but the case-insensitivity behavior of MyKafka headers is NOT emulated. Watch out for this.
- **Performance characteristics are different.** Don't benchmark against the shim and expect the same numbers in staging.

---

## Which option should I use?

| Criteria | Emulator (Option A) | Kafka + Shim (Option B) |
|---------|---------------------|------------------------|
| Stability | Meh | Good |
| API fidelity | Better (mostly) | Good enough |
| Setup complexity | Low | Medium |
| Team adoption | ~30% of teams | ~70% of teams |
| Works for integration tests | Sometimes | Yes |
| Supports reader groups well | No (buggy) | Yes |
| Resource usage | Low (~200MB) | Higher (~500MB for Kafka+ZK) |

**Our recommendation:** Use Option B (Kafka + shim) for daily development and integration tests. Use Option A (emulator) only if you specifically need to test MyKafka-native features like schema catalog integration.

---

## Troubleshooting Local Setup

### "Connection refused" when connecting to emulator/Kafka

- Is Docker running?
- Is the container actually up? `docker ps`
- Are you using the right port? (9478 for emulator, 9092 for Kafka)
- If using Docker Compose inside another Docker container (e.g., CI), use the service name (`kafka:29092`) not `localhost`

### Emulator says "stream already exists" but I just started it

You probably have a stopped container with data. `docker rm mykafka-local` and start fresh.

### Compat shim says "No bean of type MyKafkaCompatConfiguration found"

Make sure the `mykafka-compat-layer` dependency is on your classpath AND you've set `mykafka.mode=compat`. The shim is only activated when mode is `compat`.

### Tests pass locally but fail in CI

CI might not have the Nexus registry configured. For CI, we recommend using the public Kafka Docker image (`confluentinc/cp-kafka`) with the compat shim. Or use testcontainers:

```java
@Testcontainers
class MyServiceIntegrationTest {
    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.5.0")
    );

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("mykafka.mode", () -> "compat");
        registry.add("mykafka.compat.kafka-bootstrap-servers", kafka::getBootstrapServers);
        registry.add("mykafka.auth.enabled", () -> "false");
    }
}
```

### "I've been fighting this for 2 hours and nothing works"

Come talk to us: **#platform-dev-support** on Slack. We're here to help. Seriously. It's better than suffering alone. Someone on the team has probably hit the exact same issue.

---

## Quick Start (TL;DR)

If you just want to get going fast with Option B:

```bash
# 1. Start Kafka
docker-compose up -d

# 2. Add to pom.xml: mykafka-compat-layer:1.3.2

# 3. Add application-local.yml:
# mykafka.mode=compat
# mykafka.compat.kafka-bootstrap-servers=localhost:9092
# mykafka.auth.enabled=false

# 4. Run your app with spring profile "local"
SPRING_PROFILES_ACTIVE=local ./mvnw spring-boot:run
```

Done. Go write code.

---

*Questions? Ping **#platform-dev-support** on Slack. We also do office hours Tuesdays 2-3pm PT.*
