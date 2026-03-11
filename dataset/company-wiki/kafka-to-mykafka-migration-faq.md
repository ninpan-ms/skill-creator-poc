# Kafka to MyKafka Migration - FAQ

**Page owner:** Platform Engineering Team
**Last updated:** 2024-08-12 (some answers may be outdated - ping #platform-mykafka if something looks wrong)

---

## General Questions

### Why are we migrating away from Kafka?

Short version: cost and operational overhead. We're spending ~$2.3M/year on our managed Kafka clusters and the operational burden on SRE is significant. MyKafka is our internal streaming platform built on top of [REDACTED]'s distributed log service, and it integrates with our internal auth, monitoring, and deployment tooling out of the box.

There's also a strategic alignment piece - the Cloud Infrastructure org is consolidating on our own managed services where it makes sense. See the [Architecture Decision Record (ADR-2024-031)](https://confluence.internal.company.com/arch/adr-2024-031) for the full rationale.

tl;dr: cheaper, easier to operate, better integration with our stack.

### What's the timeline?

~~**Original deadline: 2024-09-30** - All Tier 1 services must be migrated by end of Q3 2024. Tier 2 services by end of Q4 2024.~~

**UPDATED:** The deadline has been extended. New timeline:
- **Tier 1 services:** 2024-12-31 (end of Q4 2024)
- **Tier 2 services:** 2025-03-31 (end of Q1 2025)
- **Tier 3 services:** 2025-06-30 (best effort)

The extension was approved in the Sept 5 tech leads meeting (see [meeting notes](team-meeting-notes-2024-q3.md)). The original timeline was unrealistic given the Streams API gap and the auth onboarding issues several teams hit.

> **Note from @jthompson:** If your team hasn't started planning yet, please reach out NOW. The Platform team can help with estimation but we're getting booked up for Q4. Don't wait until November.

### Is this mandatory?

Yes, for Tier 1 and Tier 2 services. The Kafka clusters will eventually be decommissioned (no date set yet, but probably mid-2025). If you're running on Kafka, you will need to move.

Tier 3 / internal tooling / batch jobs have more flexibility. Talk to your engineering manager.

### What about Kafka Connect?

We have a MyKafka Connect equivalent called **MyKafka Bridge**. It supports most of the common connectors (JDBC sink/source, S3 sink, Elasticsearch sink). See the [MyKafka Bridge docs](https://docs.internal.company.com/mykafka/bridge).

If you're using a connector that isn't supported yet, file a request in [PLATFORM-SUPPORT JIRA](https://jira.internal.company.com/projects/PLAT).

---

## Technical Questions

### My service uses Kafka Streams, what do I do?

This is the big one. **MyKafka does not currently support the Kafka Streams API.** The Platform team is working on a MyKafka-native stream processing SDK (codename "Rapids") but it won't be GA until Q2 2025 at the earliest.

In the meantime, your options are:
1. **Wait for Rapids** - If your migration isn't urgent, you can stay on Kafka for now. Talk to your EM and the Platform team about getting an exception.
2. **Refactor to use basic consumer/producer patterns** - If your Streams usage is simple (e.g., just stateless transformations), you might be able to rewrite using the MyKafka consumer/producer API. This is what the Payments team did for one of their services.
3. **Use the compatibility shim** - The `mykafka-compat-layer` can proxy Streams API calls, but it's experimental and has known issues with state stores. The Platform team does NOT recommend this for production Streams workloads.

Contact **@rachel.wong** or **@dave.kim** on the Platform team if you need guidance here.

### My service uses Schema Registry, what changes?

MyKafka has its own schema management built in. You'll need to register your schemas in the MyKafka Schema Catalog instead of Confluent Schema Registry.

The good news: if you're using Avro or Protobuf, the serialization format is the same. You mainly need to update your schema registry URL config and re-register your schemas. There's a migration script: `mykafka-tools schema-migrate --source-registry <old-url>`.

~~JSON Schema is not supported yet.~~ **UPDATE 2024-07-20:** JSON Schema support shipped in MyKafka 2.4. You're good.

### How do offsets work in MyKafka?

MyKafka uses **positions** instead of offsets. Conceptually similar but not identical:
- Offsets in Kafka are sequential integers (0, 1, 2, ...)
- Positions in MyKafka are opaque tokens (they look like base64 strings)

This means you **cannot** do arithmetic on positions (e.g., "current offset minus 100"). If you need to seek to a specific point, use timestamp-based seeking.

See [Dave's migration lessons learned](mykafka-migration-lessons-learned.md) for more on this - the Payments team hit some nasty bugs around this.

### What about exactly-once semantics?

MyKafka supports exactly-once delivery within a single stream. Cross-stream transactions (Kafka's transactional producer) are supported as of MyKafka 2.3 but the API is different. See the [transactions guide](https://docs.internal.company.com/mykafka/transactions).

### Can I still use Kafka for local development?

Yes! You have two options:

**Option A: MyKafka Local Emulator**
There's a Docker image that emulates the MyKafka API locally. It's... okay. It works for basic produce/consume workflows but it's flaky with consumer groups and doesn't support all features. Some teams have had good luck with it, others gave up after fighting it for a day.

```
docker pull nexus.internal.company.com/mykafka-local:latest
```

**Option B: Kafka + Compatibility Shim (recommended by most teams)**
Run regular Kafka locally (or in Docker) and use the `mykafka-compat-layer` library in your app. This translates MyKafka API calls to Kafka calls at the client level. It's not perfect but it's good enough for local dev and integration tests.

Most teams are using Option B. See [local dev setup guide](mykafka-local-dev-setup.md) for details.

### Do I need to change my topic names?

Yes. MyKafka uses **streams** instead of topics, and the naming convention is strict:

```
Format: <domain>.<service>.<stream-name>
Example: payments.checkout-service.order-events
```

All lowercase, alphanumeric and hyphens only. No underscores (this trips people up). No dots in the individual segments.

Your old topic names won't work. You'll need to coordinate the new stream names with any upstream/downstream consumers.

### What about message headers?

MyKafka supports headers but the format is slightly different. Kafka headers are `Iterable<Header>` with byte array values. MyKafka headers are a `Map<String, String>` - string keys and values only.

If you're passing binary data in headers (why?), you'll need to base64-encode it.

---

## Process Questions

### Who do I contact for help?

- **Slack:** [#kafka-to-mykafka-migration](https://slack.internal.company.com/channels/kafka-to-mykafka-migration) - main channel, monitored by Platform team
- **Slack:** [#platform-dev-support](https://slack.internal.company.com/channels/platform-dev-support) - for local dev issues
- **Office Hours:** Platform team holds migration office hours every Tuesday 2-3pm PT. [Zoom link](https://zoom.internal.company.com/j/123456789). Drop in, no appointment needed.
- **JIRA:** File issues in the [PLAT project](https://jira.internal.company.com/projects/PLAT) with label `mykafka-migration`
- **Emergency:** If MyKafka is down or you're having a production issue, page the SRE on-call via PagerDuty service `mykafka-platform`

### My team doesn't have bandwidth for this migration right now.

Talk to your EM and director. The migration is a company priority (it's in the H2 OKRs) so you should be able to get bandwidth allocated. If your team genuinely can't do it this quarter, reach out to **@jthompson** (Platform team lead) to discuss an exception.

~~Note: the VP of Engineering has said no exceptions will be granted past the original Q3 deadline.~~

**Update:** Exceptions are being handled case-by-case now. Several teams got extensions. Just communicate early.

### Is there a migration checklist?

Yes! See the [official migration playbook](https://docs.internal.company.com/mykafka/migration-playbook). It has a step-by-step checklist.

Quick version:
1. Inventory your Kafka usage (topics, consumer groups, throughput)
2. Request MyKafka namespace and service account (JIRA ticket to PLAT team, allow 2-3 business days ~~1 day~~)
3. Create streams in MyKafka
4. Update your code (see language-specific guides)
5. Test in staging
6. Coordinate cutover with upstream/downstream teams
7. Monitor for 1 week
8. Decommission old Kafka topics

---

*Something missing from this FAQ? Edit this page or ping #kafka-to-mykafka-migration on Slack.*
