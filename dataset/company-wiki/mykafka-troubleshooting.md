# MyKafka Troubleshooting Guide

**Maintained by:** SRE Team (Platform Reliability)
**Last reviewed:** 2024-09-01
**PagerDuty Service:** `mykafka-platform` ([link](https://pagerduty.internal.company.com/services/mykafka-platform))
**Grafana Dashboard:** [MyKafka Overview](https://grafana.internal.company.com/d/mykafka-overview) | [Per-Service View](https://grafana.internal.company.com/d/mykafka-per-service)
**Runbook:** [MyKafka Runbook (SRE)](https://runbooks.internal.company.com/mykafka)

---

> **NOTE TO ONCALL:** If you're here because of a PagerDuty alert, check the [Runbook](https://runbooks.internal.company.com/mykafka) first. This page is more for application teams debugging their own issues.

---

## Common Error Messages

### `TokenExpiredException: Access token has expired`

**Frequency:** This is the #1 issue we see. By far.

**What's happening:** Your MyKafka client's authentication token has expired and the automatic refresh failed.

**Common causes:**
1. **Clock skew on the host.** MyKafka tokens have a 1-hour TTL and the validation allows 30 seconds of skew. If your host's clock is off by more than that, tokens will appear expired even when they're fresh. Run `ntpstat` or check `timedatectl` on the host.

2. **IAM endpoint is unreachable.** The MyKafka client refreshes tokens by calling `iam.internal.company.com/oauth2/token`. If that endpoint is down or the host can't reach it (firewall rules, DNS issues), the refresh fails silently and you get this error when the old token expires.
   - Check: `curl -s https://iam.internal.company.com/oauth2/.well-known/health`
   - If that fails, check with the IAM team (#iam-support on Slack)

3. **Wrong auth endpoint configured.** There are two auth endpoints. You want `iam.internal.company.com/oauth2`, NOT `auth.internal.company.com`. The legacy endpoint doesn't support MyKafka token format.
   - Check your config: `mykafka.auth.token-endpoint`
   - Should be: `https://iam.internal.company.com/oauth2/token`

4. **Service account credentials rotated/revoked.** Check if your service account is still active in [IAM Console](https://iam.internal.company.com/console).

**Quick fix:** Restart the affected service instances. This forces a fresh token acquisition. But figure out the root cause or it'll happen again.

**Related alert:** `mykafka_auth_token_refresh_failures_total` metric in Grafana.

---

### `StreamNotFoundException: Stream '<name>' not found in namespace '<ns>'`

**What's happening:** Your client is trying to produce to or consume from a stream that doesn't exist (or that your service account doesn't have visibility into).

**Common causes:**

1. **Typo in stream name.** MyKafka stream names are strict. They MUST follow the format `<domain>.<service>.<stream-name>`. All lowercase. Only alphanumeric characters and hyphens in each segment. No underscores. No trailing dots.
   - `payments.checkout-service.order-events` - GOOD
   - `payments.checkout_service.order-events` - BAD (underscore)
   - `Payments.checkout-service.order-events` - BAD (uppercase)
   - `payments.checkout-service.order-events.` - BAD (trailing dot)

2. **Stream doesn't exist yet.** Streams need to be created before use (unlike Kafka's auto-create behavior). Use `mykafka-tools stream list --namespace <ns>` to check, and `mykafka-tools stream create` to create it.

3. **Wrong namespace.** Each environment has its own namespace. Common mistake is using the prod stream name in staging. Check your `mykafka.namespace` config.
   - Prod: `prod-us-east-1`, `prod-us-west-2`, `prod-eu-west-1`
   - Staging: `staging-us-east-1`
   - Dev: `dev-shared`

4. **Permissions issue masquerading as not found.** If your service account doesn't have `stream:read` permission on a stream, MyKafka returns "not found" instead of "access denied." This is a security feature (prevents stream enumeration) but it's confusing. Check your service account permissions in IAM Console.

---

### `ShardRebalanceException: Rebalance in progress`

**What's happening:** The reader group is redistributing shards among consumers. During a rebalance, reads are paused.

**When this is normal:**
- When you deploy a new version of your service (instances starting/stopping)
- When a consumer instance crashes and gets restarted
- Autoscaling events

**When this is a problem:**
- If you see constant rebalances (more than 1 per hour outside of deployments), something is wrong:
  - **Session timeout too short.** Default is 10 seconds. If your message processing takes longer than this, the broker thinks your consumer is dead and triggers a rebalance. Increase `mykafka.reader.session-timeout-ms`.
  - **Heartbeat interval too long.** Should be < 1/3 of session timeout. Check `mykafka.reader.heartbeat-interval-ms`.
  - **Memory pressure / GC pauses.** Long GC pauses can cause missed heartbeats. Check your JVM metrics.

**Grafana panel:** "Reader Group Rebalance Rate" on the [Per-Service Dashboard](https://grafana.internal.company.com/d/mykafka-per-service)

---

### `MessageTooLargeException: Message size <N> exceeds maximum <M>`

**What's happening:** You're trying to produce a message that exceeds the stream's max message size.

**Default limit:** 1 MB (1,048,576 bytes)

**Fix options:**
1. Make your messages smaller (compress, remove unnecessary fields, etc.)
2. Request a limit increase for your stream - file a JIRA ticket to PLAT with the stream name and desired limit. Max we support is 10MB. Anything above that, you need to rethink your architecture (use object storage + reference pattern).

**Note:** The Kafka default was often configured higher (we had many services at 10MB). This catches people during migration.

---

### `WriteTimeoutException: Write operation timed out after <N>ms`

**What's happening:** The producer couldn't get acknowledgment from MyKafka within the timeout period.

**Common causes:**
1. **MyKafka cluster issue.** Check the [MyKafka Overview Dashboard](https://grafana.internal.company.com/d/mykafka-overview) for cluster-wide latency spikes. If it's a cluster issue, page `mykafka-platform`.
2. **Network issues between your service and MyKafka.** Check for packet loss, DNS resolution issues.
3. **Producer is overloaded.** If you're producing faster than MyKafka can accept, the send buffer fills up. Check `mykafka_producer_buffer_utilization` metric.

**Default timeout:** 30 seconds. You can increase with `mykafka.producer.write-timeout-ms` but if you need more than 30s, there's probably a bigger issue.

---

### `PositionOutOfRangeException: Position '<token>' is no longer valid`

**What's happening:** Your consumer is trying to seek to a position that no longer exists in the stream (the data has been expired/compacted).

**Common causes:**
1. **Consumer was offline for longer than the stream's retention period.** Default retention is 7 days. If your consumer was down for more than that, its stored position points to data that's been deleted.
2. **Stream was recreated.** If someone deleted and recreated the stream, old positions are invalid.

**Fix:** Reset your reader group position (see "My reader group is stuck" below).

---

## Common Scenarios

### My reader group is stuck / I need to reset positions

**Symptoms:** Consumer is running but not processing any messages. Lag is increasing. No errors in logs (or seeing `PositionOutOfRangeException`).

**Steps to reset:**

1. **Stop all consumers in the reader group.** This is important - resetting while consumers are running causes undefined behavior.

2. **Use mykafka-tools to reset:**

   Reset to latest (skip all existing messages, start fresh):
   ```bash
   mykafka-tools reader-group reset \
     --namespace <ns> \
     --group <reader-group-id> \
     --stream <stream-name> \
     --to latest
   ```

   Reset to earliest (reprocess everything):
   ```bash
   mykafka-tools reader-group reset \
     --namespace <ns> \
     --group <reader-group-id> \
     --stream <stream-name> \
     --to earliest
   ```

   Reset to a specific timestamp:
   ```bash
   mykafka-tools reader-group reset \
     --namespace <ns> \
     --group <reader-group-id> \
     --stream <stream-name> \
     --to timestamp \
     --timestamp "2024-08-15T10:30:00Z"
   ```

3. **Restart your consumers.**

4. **Verify with:**
   ```bash
   mykafka-tools reader-group describe \
     --namespace <ns> \
     --group <reader-group-id>
   ```

> **WARNING:** Resetting to `earliest` on a high-volume stream can cause a flood of reprocessed messages. Make sure your service (and downstream dependencies) can handle the spike. Consider resetting to a recent timestamp instead.

---

### Consumer lag is increasing

**Check these in order:**

1. **Is the consumer actually running?** (You'd be surprised how often this is the answer.)
   ```bash
   mykafka-tools reader-group describe --namespace <ns> --group <group-id>
   ```
   Look at the "Active Members" count.

2. **Is the consumer processing slowly?**
   - Check your service's CPU, memory, and dependency latency (DB, HTTP calls, etc.)
   - Check `mykafka_reader_records_processed_per_second` metric
   - Common cause: a downstream dependency (database, API) is slow, which slows your message processing

3. **Do you need more consumers?** (i.e., more parallelism)
   - Check how many shards your stream has: `mykafka-tools stream describe --namespace <ns> --stream <name>`
   - You can't have more consumers than shards. If you have 8 shards and 8 consumers and still can't keep up, you need to request more shards.

4. **Is there a producer spike?** Maybe the lag isn't because consumers are slow, but because producers suddenly increased volume. Check the producer metrics on Grafana.

**Grafana panel:** "Reader Group Lag" on [Per-Service Dashboard](https://grafana.internal.company.com/d/mykafka-per-service)

**Alert threshold:** We alert when lag exceeds 10,000 messages for more than 5 minutes for Tier 1 services. You can customize this in your service's monitoring config.

---

### Connecting to MyKafka from local machine

See the [Local Dev Setup Guide](mykafka-local-dev-setup.md).

Short version: You CAN'T connect to staging/prod MyKafka from your laptop. It's VPC-internal only. For local development, use the MyKafka Docker emulator or the Kafka compatibility shim.

---

### "It was working yesterday and we didn't change anything"

Checklist:
- [ ] Did someone rotate the service account credentials? Check IAM Console audit log.
- [ ] Was there a MyKafka platform update? Check #mykafka-announcements on Slack.
- [ ] Did a dependency change? (e.g., IAM endpoint, DNS)
- [ ] Did the stream configuration change? (e.g., someone changed retention, max message size)
- [ ] Is it a capacity issue? (e.g., traffic grew and you need more shards)
- [ ] Check the [MyKafka Status Page](https://status.internal.company.com/mykafka)

---

## Useful Commands

```bash
# List all streams in a namespace
mykafka-tools stream list --namespace prod-us-east-1

# Describe a stream (shards, retention, config)
mykafka-tools stream describe --namespace prod-us-east-1 --stream payments.checkout.order-events

# Describe a reader group (members, positions, lag)
mykafka-tools reader-group describe --namespace prod-us-east-1 --group checkout-processor-group

# Tail a stream (useful for debugging)
mykafka-tools stream tail --namespace staging-us-east-1 --stream payments.checkout.order-events --limit 10

# Produce a test message
mykafka-tools stream produce --namespace dev-shared --stream test.myservice.test-events --message '{"test": true}'

# Check auth / connectivity
mykafka-tools auth check --namespace prod-us-east-1
```

---

## Escalation Path

1. **Your team** - Most issues are application-level. Check your code, config, and dependencies first.
2. **#kafka-to-mykafka-migration** on Slack - For migration-specific questions.
3. **#platform-dev-support** on Slack - For MyKafka usage questions. Platform team monitors during business hours (9am-6pm PT).
4. **JIRA ticket to PLAT** - For non-urgent issues, feature requests, config changes.
5. **PagerDuty** - Service `mykafka-platform`. **Only for production-impacting issues.** If you page us for a staging issue at 3am we will find you. (Kidding. Mostly.)

---

*Last updated by @kevin.okafor (SRE). If anything here is wrong or outdated, please ping me or edit directly.*
