# MyKafka Migration - Lessons Learned (Payments Team)

**Author:** Dave Chen (@dave.chen), Payments Team
**Date:** 2024-08-28
**Service:** `checkout-payment-processor`
**Migration JIRA Epic:** [PAY-4521](https://jira.internal.company.com/browse/PAY-4521)

---

Hey all - we just finished migrating `checkout-payment-processor` from Kafka to MyKafka and I wanted to write up what we learned since a lot of teams are about to go through this. This was our most critical service (processes ~45k messages/sec at peak) so we were pretty nervous about it. Overall it went okay but there were definitely some rough edges.

## The Good

- MyKafka's auth integration with our internal IAM is genuinely nice. Once you get past the initial setup (more on that below...) you never have to think about credentials rotation again.
- Monitoring is better out of the box. The built-in Grafana dashboards are way more useful than what we had with Kafka.
- Tail latency improved. We saw p99 latency drop from ~45ms to ~28ms for produce operations. The Platform team said this is because MyKafka uses a different replication protocol. Whatever, it's faster.
- The MyKafka CLI (`mykafka-tools`) is actually pretty good. Way better than the old Kafka CLI tools.

## The Bad (Gotchas We Hit)

### 1. Offset vs Position Semantics (cost us 2 days)

This is the biggest one. In Kafka, offsets are sequential integers. We had logic that did things like "seek back 1000 offsets" or "calculate lag by subtracting consumer offset from latest offset." **None of this works with MyKafka.**

MyKafka positions are opaque tokens. You cannot do arithmetic on them. You cannot compare them with `<` or `>`. The ONLY thing you can do is:
- Store them (they're strings)
- Pass them back to the `seekToPosition()` API
- Use timestamp-based seeking as an alternative

We had to refactor all our offset-tracking code. The lag calculation was especially tricky - we ended up using MyKafka's built-in lag metrics API instead of computing it ourselves.

**PR:** [PAY-4521-offset-refactor](https://github.internal.company.com/payments/checkout-processor/pull/847)
**JIRA:** [PAY-4533](https://jira.internal.company.com/browse/PAY-4533)

### 2. Header Format Differences (cost us half a day)

Kafka headers can have byte[] values. MyKafka headers are String -> String only. We were passing a serialized protobuf in a header for tracing correlation (don't ask why, it's legacy). Had to switch to base64 encoding.

Also: MyKafka header keys are case-insensitive and get lowercased. We had headers like `X-Correlation-ID` that became `x-correlation-id`. This broke a downstream service that was doing exact-match lookups. Fun times.

**PR:** [PAY-4521-header-compat](https://github.internal.company.com/payments/checkout-processor/pull/851)

### 3. Auth Setup Was Painful (cost us 3 days)

Oh boy. Getting the service account working in staging took THREE DAYS. Here's what happened:

1. We filed the JIRA ticket (PLAT-8832) to request a MyKafka service account
2. Got the account created after 2 days (Platform team was backlogged)
3. The account didn't have the right permissions for our streams - had to go back and forth with Platform team
4. Turns out there's a difference between `stream:read` and `stream:consume` permissions. We needed both. This is not documented anywhere obvious.
5. The token exchange endpoint was returning 403s that had a completely unhelpful error message. Rachel from Platform team eventually figured out our service was hitting the wrong auth endpoint (there are two: `auth.internal.company.com` for legacy services and `iam.internal.company.com/oauth2` for MyKafka - guess which one the docs pointed to?)

**My advice:** File your service account request EARLY. Like, the day you start the migration. And request both `stream:read`, `stream:consume`, `stream:write`, and `stream:produce` on all your streams. You can always remove permissions later.

**JIRA:** [PLAT-8832](https://jira.internal.company.com/browse/PLAT-8832), [PLAT-8847](https://jira.internal.company.com/browse/PLAT-8847)

### 4. Consumer Group -> Reader Group Behavior Differences

MyKafka calls them "reader groups" instead of "consumer groups." Mostly the same concept but there's one critical difference: **MyKafka reader groups have a default session timeout of 10 seconds** (Kafka default was 45 seconds in our config).

Our payment processing sometimes takes longer than 10 seconds for a batch (we do DB writes). We started getting constant rebalances. Took us a while to figure out because the rebalance logs look different in MyKafka and we didn't know what to grep for.

Fix: Set `mykafka.reader.session-timeout-ms=60000` in config. Or better yet, use async acknowledgment.

### 5. Message Ordering Guarantees

Kafka guarantees ordering within a partition. MyKafka guarantees ordering within a "shard" (their partition equivalent) BUT - and this is subtle - the default shard assignment strategy is different. We had to explicitly set `shardKeyExpression` to match our old partitioning scheme. Otherwise messages for the same payment ID could end up in different shards.

## Performance Comparison

| Metric | Kafka (before) | MyKafka (after) | Notes |
|--------|----------------|-----------------|-------|
| Produce p50 latency | 5ms | 4ms | Slightly better |
| Produce p99 latency | 45ms | 28ms | Noticeably better |
| Consume throughput | 52k msg/sec | 48k msg/sec | Slightly worse, but acceptable |
| End-to-end latency | 12ms p50 | 11ms p50 | About the same |
| CPU usage (producer) | 15% | 18% | MyKafka client is heavier? |
| Memory usage | 512MB | 680MB | Position tracking caching? |

The slightly higher resource usage is a bit annoying but the Platform team said they're optimizing the client library. We can live with it for now.

## Tips for Testing

1. **Don't trust the local emulator for integration tests.** We wasted a day debugging a test failure that turned out to be a bug in the emulator, not our code. Use the staging MyKafka cluster for proper integration testing.

2. **Write a smoke test that validates your consumer group rebalancing behavior.** This is where we found the session timeout issue. Start 3 consumers, kill one, make sure the others pick up the orphaned shards within your expected timeframe.

3. **Test with realistic message sizes.** MyKafka has a default max message size of 1MB (Kafka was 10MB in our config). We had some payment events with large metadata that got rejected in staging. You can increase the limit but it requires a stream-level config change (JIRA ticket to Platform team).

4. **Dual-write during the transition.** We ran both Kafka and MyKafka producers in parallel for 2 weeks. Consumed from MyKafka but had Kafka as a fallback. This gave us confidence and a rollback path.

5. **Check your deserialization error handling.** The MyKafka deserializer throws different exception types. If you have catch blocks for `SerializationException`, they won't catch `MyKafkaDeserializationException`. Ask me how I know.

## If I Had To Do It Again...

1. **I'd file the service account request 2 weeks before starting the code changes.** The auth setup was the biggest time sink and it was all waiting, not working.

2. **I'd read the position semantics docs more carefully upfront** instead of assuming they work like Kafka offsets. Would've saved us 2 days of debugging.

3. **I'd set up the monitoring dashboards BEFORE the migration**, not after. The Platform team provides Grafana dashboard templates - use them. We were flying blind for the first few days of the cutover.

4. **I'd talk to the Search team first.** Turns out they had already migrated and hit most of the same issues we did. Could've saved a lot of time. Check if any team in your org has already migrated and learn from their experience.

5. **I wouldn't bother with the local MyKafka emulator.** Just use Kafka locally with the compat shim. The emulator caused more problems than it solved for us.

## Timeline

For reference, here's how long the migration took us:
- **Planning/estimation:** 3 days
- **Service account setup + waiting:** 5 days (should be 2 if Platform team isn't backlogged)
- **Code changes:** 4 days
- **Testing in staging:** 5 days
- **Dual-write period in prod:** 10 days
- **Full cutover + monitoring:** 3 days
- **Total: ~6 weeks** (with a lot of wait time)

The official estimate from the Platform team was "2-3 sprints." That's about right if nothing goes wrong. Budget for 4 sprints to be safe.

---

Hope this helps someone. Happy to answer questions - find me on Slack @dave.chen or drop by the Payments team area (Building 3, 2nd floor).

*-- Dave*

---

**Comments:**

> **@sarah.martinez** (2024-09-02): This is super helpful Dave, thanks! We're about to start migrating order-processing and the header case-sensitivity thing would've definitely bitten us. One question - did you use the `mykafka-spring-boot-starter` or the raw client library?

> **@dave.chen** (2024-09-02): @sarah.martinez We used the raw client because our service isn't Spring Boot (it's Micronaut). But I know the Search team used the Spring Boot starter and liked it. Check with @sarah.martinez actually I think you wrote a guide for that?

> **@sarah.martinez** (2024-09-03): Yeah I wrote up a Spring Boot specific guide, I'll link it here once it's on the wiki.

> **@tom.nguyen** (2024-09-10): +1 on the auth pain. We just went through the same thing on the Inventory service. FWIW the Platform team told me they're streamlining the service account provisioning process. Should be self-service by end of Q4.
