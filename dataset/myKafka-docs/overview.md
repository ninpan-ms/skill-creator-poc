# MyKafka Platform - Architecture Overview

**Version:** 2.4.1
**Last Updated:** 2024-11-15
**Owner:** Platform Engineering Team
**Status:** Production

---

## What is MyKafka?

MyKafka is our internal distributed event streaming platform, purpose-built to address the
specific needs of our microservice architecture. Originally developed in 2021 by the Platform
Engineering team (led by @dchen and @mwilliams), MyKafka started as a thin wrapper around
Apache Kafka but has since evolved into a fully managed platform with its own SDK, tooling,
and operational model.

> **Why not just use Kafka directly?**
>
> We evaluated running open-source Kafka directly, but found that teams were repeatedly
> solving the same problems: authentication integration, schema management, consumer group
> coordination, and monitoring. MyKafka standardizes all of this into a single platform with
> opinionated defaults that work for 90% of use cases.

### Key Differences from Apache Kafka

While MyKafka is built on top of Kafka internals, we've made several deliberate terminology
and API changes to better reflect our domain model and reduce confusion for developers who
aren't Kafka experts:

| Apache Kafka Concept | MyKafka Equivalent | Notes |
|---|---|---|
| Topic | **Stream** | We use "stream" to emphasize the continuous nature of data flow |
| Consumer Group | **Reader Group** | More intuitive naming |
| Offset | **Position** | Reflects where a reader is in the stream |
| Partition | **Partition** | (unchanged) |
| Producer | **Publisher** | |
| Consumer | **Reader** | |
| Broker | **Node** | MyKafka cluster nodes |
| Schema Registry | **Built-in Schema Validation** | No separate service needed |

---

## Architecture

```
                           MyKafka Platform (v2.4.1)
  ┌──────────────────────────────────────────────────────────────────┐
  │                                                                  │
  │   ┌─────────────┐    ┌─────────────────────────────────────┐    │
  │   │  Auth Proxy  │    │         Control Plane               │    │
  │   │  (Port 9100) │    │  ┌───────────┐  ┌───────────────┐  │    │
  │   │              │───>│  │  Stream    │  │  Schema        │  │    │
  │   │  Token-based │    │  │  Manager   │  │  Validator     │  │    │
  │   │  auth via    │    │  └───────────┘  └───────────────┘  │    │
  │   │  internal    │    │  ┌───────────┐  ┌───────────────┐  │    │
  │   │  auth svc    │    │  │  Reader   │  │  Position      │  │    │
  │   └─────────────┘    │  │  Group Mgr │  │  Tracker       │  │    │
  │         │             │  └───────────┘  └───────────────┘  │    │
  │         ▼             └─────────────────────────────────────┘    │
  │   ┌──────────────────────────────────────────────────┐          │
  │   │                 Data Plane                        │          │
  │   │                                                   │          │
  │   │   ┌──────┐  ┌──────┐  ┌──────┐  ┌──────┐       │          │
  │   │   │Node 1│  │Node 2│  │Node 3│  │Node N│       │          │
  │   │   │      │  │      │  │      │  │      │       │          │
  │   │   └──────┘  └──────┘  └──────┘  └──────┘       │          │
  │   │                                                   │          │
  │   └──────────────────────────────────────────────────┘          │
  │                                                                  │
  │   ┌──────────────────────────────────────────────────┐          │
  │   │              Metrics & Monitoring                  │          │
  │   │   Prometheus endpoints + internal dashboards      │          │
  │   └──────────────────────────────────────────────────┘          │
  │                                                                  │
  └──────────────────────────────────────────────────────────────────┘

        ┌──────────┐                          ┌──────────┐
        │Publisher  │──── writes to ────────> │  Stream   │
        │(app)     │                          │          │
        └──────────┘                          │ ┌──────┐ │
                                              │ │Part-0│ │
        ┌──────────┐                          │ ├──────┤ │
        │Reader    │<─── reads from ────────  │ │Part-1│ │
        │(app)     │                          │ ├──────┤ │
        └──────────┘                          │ │Part-2│ │
                                              │ └──────┘ │
                                              └──────────┘
```

## Core Concepts

### Streams

A **stream** is an ordered, immutable sequence of messages organized into partitions. Streams
are the primary abstraction for data in MyKafka. Each stream has:

- A **name** (e.g., `order-events`, `user-activity`)
- One or more **partitions** (default: 6 in production)
- A **retention policy** (default: 7 days, configurable per stream)
- An optional **schema** for message validation

Streams are created either through the MyKafka Admin CLI (`mk-admin`) or via the self-service
portal at https://mykafka-portal.internal.company.com.

```
  Stream: order-events
  ┌─────────────────────────────────────────────────────────────┐
  │                                                             │
  │  Partition 0:  [msg0][msg1][msg2][msg3][msg4] ──────>      │
  │                                                             │
  │  Partition 1:  [msg0][msg1][msg2] ──────>                  │
  │                                                             │
  │  Partition 2:  [msg0][msg1][msg2][msg3][msg4][msg5] ──>    │
  │                                                             │
  └─────────────────────────────────────────────────────────────┘

  Each message within a partition has a unique POSITION (monotonically increasing).
  Messages are distributed across partitions by key hash (or round-robin if no key).
```

### Partitions

Partitions provide parallelism. Messages with the same key always go to the same partition,
guaranteeing ordering per key. The number of partitions determines the maximum parallelism
for readers in a reader group.

**Partition count guidelines:**
- Low throughput (< 1K msg/sec): 3 partitions
- Medium throughput (1K-10K msg/sec): 6 partitions (default)
- High throughput (> 10K msg/sec): 12-24 partitions (consult Platform Engineering)

### Reader Groups

A **reader group** is a set of reader instances that cooperatively consume from a stream.
Each partition is assigned to exactly one reader in the group at any time.

```
  Reader Group: "order-processor"

  ┌──────────────────────────────────────────────┐
  │                                              │
  │  Reader-1  <──── Partition 0, Partition 1    │
  │                                              │
  │  Reader-2  <──── Partition 2, Partition 3    │
  │                                              │
  │  Reader-3  <──── Partition 4, Partition 5    │
  │                                              │
  └──────────────────────────────────────────────┘

  If Reader-2 goes down, its partitions are REASSIGNED
  to Reader-1 and Reader-3 (rebalancing).
```

When a reader joins or leaves a group, a **reassignment** occurs (analogous to Kafka's
rebalancing). You can hook into this via the `ReassignmentCallback` interface.

### Positions

A **position** is a sequential identifier for a message within a partition. Positions start
at 0 and increment by 1 for each message. Reader groups track their current position in each
partition, which allows them to resume from where they left off after a restart.

Position management:
- **Auto-commit** (default): Positions are committed automatically at a configurable interval (default: 5 seconds)
- **Manual commit**: Call `commitPositions()` explicitly for at-least-once or exactly-once semantics

### Publishers and Readers

- **MyKafkaPublisher** - sends messages to a stream. Thread-safe, should be reused.
- **MyKafkaReader** - reads messages from a stream within a reader group. NOT thread-safe.

---

## Authentication

MyKafka uses **token-based authentication** via our internal auth service. There is no
SASL/PLAIN or SASL/SCRAM like in open-source Kafka. Instead:

1. Your application obtains a service token from the auth service (automatically handled
   if you use the `mykafka-spring-boot-starter`)
2. The token is passed in the connection handshake on port **9100**
3. The Auth Proxy validates the token and establishes the session

See the [Configuration Guide](configuration-guide.md) for auth setup details.

## Cluster Topology

| Environment | Cluster Address | Nodes | Notes |
|---|---|---|---|
| Development | `mykafka-dev.internal.company.com:9100` | 3 | Shared, data wiped weekly |
| Staging | `mykafka-staging.internal.company.com:9100` | 5 | Mirrors prod topology |
| Production | `mykafka-prod.internal.company.com:9100` | 12 | HA, multi-AZ |

> **Note:** All clusters require VPN or internal network access. If you're having connection
> issues, check with the SRE Team (#sre-support on Slack).

## Schema Validation

Unlike Apache Kafka, which requires a separate Schema Registry, MyKafka has **built-in
schema validation**. When you create a stream, you can optionally attach an Avro or JSON
Schema. Messages that don't conform to the schema will be rejected at publish time.

```
  Publisher ──> [Message] ──> Schema Validator ──> Stream
                                    │
                                    ▼ (rejected)
                              PublishException
                              "Schema validation failed"
```

Schemas are managed through the Admin CLI or portal. See the
[wiki page](https://wiki.internal.company.com/display/PE/MyKafka+Schema+Management) for
details on schema evolution rules.

---

## Version History

| Version | Date | Highlights |
|---|---|---|
| 2.4.1 | 2024-10 | Bug fixes, improved reassignment speed |
| 2.4.0 | 2024-07 | Built-in dead letter stream support |
| 2.3.x | 2024-01 - 2024-06 | Schema validation GA, new metrics |
| 2.2.x | 2023-06 - 2023-12 | Spring Boot starter, auto-config |
| 2.1.x | 2023-01 - 2023-05 | Reader group improvements |
| 2.0.0 | 2022-09 | Major API overhaul, builder pattern config |
| 1.x | 2021-03 - 2022-08 | Initial release, properties-based config (deprecated) |

## Further Reading

- [Quick Start Guide](quickstart.md)
- [Configuration Guide](configuration-guide.md)
- [SDK API Reference](sdk-api-reference.md)
- [Error Handling](error-handling.md)
- [Monitoring](monitoring.md)
- [Spring Boot Integration](spring-boot-integration.md)
- [Internal Wiki - MyKafka Home](https://wiki.internal.company.com/display/PE/MyKafka)
- [JIRA Project](https://jira.internal.company.com/projects/MYKAFKA)

---

*Questions? Reach out to #mykafka-support on Slack or file a JIRA ticket under the MYKAFKA project.*
