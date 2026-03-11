# Infrastructure Standards for MyKafka Platform

| Field | Value |
|---|---|
| **Document Number** | INF-STD-005 |
| **Version** | 2.3 |
| **Classification** | Internal - Engineering |
| **Approved By** | Robert Nakamura, Director of Infrastructure |
| **Effective Date** | 2024-04-01 |
| **Last Reviewed** | 2024-10-22 |
| **Next Review Date** | 2025-04-01 |
| **Owner** | Platform Engineering - Infrastructure Team |
| **Distribution** | Engineering Teams, SRE, DevOps |
| **Related Documents** | CS-MSG-003, SEC-POL-012, MIG-PLB-007 |

---

## 1. Purpose

This document defines the infrastructure standards, configurations, and operational procedures for the MyKafka messaging platform. It covers cluster topology, environment configurations, resource provisioning, monitoring, and operational support.

All engineering teams deploying applications that interact with MyKafka must comply with the standards outlined in this document.

> **Note:** This document covers MyKafka infrastructure only. For legacy Apache Kafka infrastructure (being decommissioned per CS-MSG-003), refer to the archived document INF-STD-003 (Kafka Infrastructure Standards).

---

## 2. Cluster Environments

### 2.1 Environment Overview

The organization operates three MyKafka environments aligned with the standard software delivery lifecycle:

| Environment | Purpose | SLA | Availability |
|---|---|---|---|
| **Development (dev)** | Development and initial integration testing | Best effort | Business hours (M-F, 8am-8pm ET) |
| **Staging (stg)** | Pre-production testing, performance testing, UAT | 99.5% | 24/7 (reduced support on weekends) |
| **Production (prod)** | Live production workloads | 99.95% | 24/7 |

### 2.2 Connection Points

#### Development Environment

| Property | Value |
|---|---|
| **Connection Points** | `mykafka-dev-01:9100` |
| **Node Count** | 1 |
| **Schema Registry** | `https://schema-registry-dev.internal:8085` |
| **Admin UI** | `https://mykafka-admin-dev.internal` |
| **Network** | Corporate VPN required |

```yaml
# Dev configuration
mykafka:
  connection:
    points: mykafka-dev-01:9100
```

#### Staging Environment

| Property | Value |
|---|---|
| **Connection Points** | `mykafka-stg-01:9100,mykafka-stg-02:9100` |
| **Node Count** | 2 |
| **Schema Registry** | `https://schema-registry-stg.internal:8085` |
| **Admin UI** | `https://mykafka-admin-stg.internal` |
| **Network** | Corporate VPN or staging VPC |

```yaml
# Staging configuration
mykafka:
  connection:
    points: mykafka-stg-01:9100,mykafka-stg-02:9100
```

#### Production Environment

| Property | Value |
|---|---|
| **Connection Points** | `mykafka-prod-01:9100,mykafka-prod-02:9100,mykafka-prod-03:9100` |
| **Node Count** | 3 (expandable) |
| **Schema Registry** | `https://schema-registry-prod.internal:8085` |
| **Admin UI** | `https://mykafka-admin-prod.internal` (read-only for non-Platform teams) |
| **Network** | Production VPC only |

```yaml
# Production configuration
mykafka:
  connection:
    points: mykafka-prod-01:9100,mykafka-prod-02:9100,mykafka-prod-03:9100
```

### 2.3 Port Assignments

| Port | Protocol | Purpose |
|---|---|---|
| 9100 | TCP (TLS) | Client connections (publishers/readers) |
| 9101 | TCP (TLS) | Inter-node communication |
| 9102 | HTTP(S) | Admin API |
| 9103 | HTTP(S) | Metrics endpoint (Prometheus) |
| 8085 | HTTP(S) | Schema Registry |

> **Important:** All connections on all ports require TLS per SEC-POL-012. Plaintext connections are blocked at the network level.

### 2.4 Environment Parity

Teams must maintain environment parity to the maximum extent possible. The following differences between environments are expected and acceptable:

| Configuration | Dev | Staging | Production |
|---|---|---|---|
| Node count | 1 | 2 | 3+ |
| Replica count | 1 | 2 | 3 |
| Default segments | 3 | 6 | 6 |
| Retention (default) | 3 days | 7 days | 14 days |
| TLS | Required | Required | Required (mTLS) |
| Auth | Service account | Service account | Service account (mTLS + OAuth2) |

---

## 3. Resource Provisioning

### 3.1 Provisioning Process

All MyKafka resource requests are managed through **ServiceNow**. Self-service stream creation is available in the **dev environment only** via the Stream Registry portal.

| Resource | Dev | Staging | Production |
|---|---|---|---|
| Stream creation | Self-service (Stream Registry) | ServiceNow ticket | ServiceNow ticket |
| ACL changes | Self-service (Stream Registry) | ServiceNow ticket | ServiceNow ticket + approval |
| Resource increase | #messaging-platform Slack | ServiceNow ticket | ServiceNow ticket + approval |
| Service account | Self-service (IdP portal) | ServiceNow ticket | ServiceNow ticket + security review |

### 3.2 ServiceNow Ticket Templates

Use the following ServiceNow templates for MyKafka requests:

| Template | Purpose | SLA |
|---|---|---|
| `MK-STREAM-REQUEST` | Create new stream(s) | 2 business days (stg), 5 business days (prod) |
| `MK-ACL-REQUEST` | Modify stream permissions | 1 business day (stg), 2 business days (prod) |
| `MK-RESOURCE-REQUEST` | Change stream configuration (segments, retention, etc.) | 3 business days |
| `MK-ACCOUNT-REQUEST` | Provision service account | 2 business days |
| `MK-INCIDENT` | Report an infrastructure issue | Per severity (see Section 7) |

### 3.3 Required Information for Stream Creation

When requesting a new stream, provide the following information:

1. **Stream name** (following CS-MSG-003 naming conventions)
2. **Owning team** and team lead
3. **Data classification** (Public/Internal/Confidential/Restricted)
4. **Expected throughput** (messages/second, average and peak)
5. **Expected message size** (average and maximum)
6. **Retention requirement** (within policy limits per SEC-POL-012)
7. **Number of segments** (or accept the default)
8. **Schema** (Avro or JSON Schema file attached)
9. **Consumer teams** (list of teams that will read from this stream)
10. **Environment(s)** (dev/staging/prod)

---

## 4. Stream Configuration Standards

### 4.1 Segment (Partition) Guidelines

| Category | Default Segments | Criteria |
|---|---|---|
| **Standard** | **6** | < 1,000 messages/second |
| **High Throughput** | **12** | 1,000 - 10,000 messages/second |
| **Ultra High Throughput** | Custom (24+) | > 10,000 messages/second (requires Platform Engineering review) |

**Guidelines for choosing segment count:**

- Segment count should be at least equal to the maximum number of concurrent consumer instances expected
- More segments = higher parallelism but more overhead
- Segment count can be increased but **cannot be decreased** without recreating the stream
- For ordering-sensitive workloads, ensure that related messages share the same key to guarantee segment-level ordering

### 4.2 Replication

| Environment | Replica Count | Min In-Sync Replicas |
|---|---|---|
| **Development** | **1** | 1 |
| **Staging** | **2** | 1 |
| **Production** | **3** | 2 |

> **Production streams MUST have a replica count of 3.** This is enforced by the platform and cannot be overridden. A replica count of 3 with min in-sync replicas of 2 ensures that the cluster can tolerate the loss of one node without data loss.

### 4.3 Retention Configuration

Default retention values per environment:

| Environment | Default | Maximum |
|---|---|---|
| Development | 3 days | 7 days |
| Staging | 7 days | 30 days |
| Production | 14 days | 30 days (standard) / 7 years (compliance) |

Retention beyond 30 days in production requires compliance justification (see SEC-POL-012, Section 7).

### 4.4 Compaction

Stream compaction (log compaction) is available for streams where only the latest value per key is needed (e.g., state snapshots, configuration streams).

To enable compaction, set `cleanup.policy: compact` in the stream configuration. Compacted streams do not have a time-based retention limit but are subject to the segment size limit.

### 4.5 Message Size Limits

| Environment | Max Message Size |
|---|---|
| Development | 1 MB |
| Staging | 512 KB |
| Production | 512 KB |

> **Note:** CS-MSG-003 specifies 256KB as the recommended maximum for application messages. The 512KB platform limit provides headroom for headers and serialization overhead. Applications should design for 256KB maximum payload size. Messages exceeding the platform limit will be rejected.

---

## 5. Networking and Security

### 5.1 Network Architecture

```
┌──────────────────────────────────────────────────────┐
│                    Production VPC                      │
│                                                        │
│   ┌─────────────┐  ┌─────────────┐  ┌─────────────┐ │
│   │ mykafka-    │  │ mykafka-    │  │ mykafka-    │ │
│   │ prod-01     │  │ prod-02     │  │ prod-03     │ │
│   │ :9100-9103  │  │ :9100-9103  │  │ :9100-9103  │ │
│   └──────┬──────┘  └──────┬──────┘  └──────┬──────┘ │
│          │                 │                 │         │
│   ┌──────┴─────────────────┴─────────────────┘        │
│   │           Internal Load Balancer                  │
│   └──────────────────┬───────────────────────┘        │
│                      │                                 │
│   ┌──────────────────┴───────────────────────┐        │
│   │         Service Mesh (Istio)              │        │
│   └──────────────────┬───────────────────────┘        │
│                      │                                 │
│   ┌─────────┐  ┌─────────┐  ┌─────────┐             │
│   │ Service │  │ Service │  │ Service │  ...         │
│   │    A    │  │    B    │  │    C    │              │
│   └─────────┘  └─────────┘  └─────────┘             │
│                                                        │
└──────────────────────────────────────────────────────┘
```

### 5.2 Firewall Rules

| Source | Destination | Port | Protocol | Purpose |
|---|---|---|---|---|
| Application pods | MyKafka nodes | 9100 | TCP/TLS | Client connections |
| MyKafka nodes | MyKafka nodes | 9101 | TCP/TLS | Inter-node replication |
| Monitoring | MyKafka nodes | 9103 | HTTPS | Metrics scraping |
| Admin tools | MyKafka nodes | 9102 | HTTPS | Admin API |

Firewall rules are managed by the Network Engineering team. Changes require a ServiceNow ticket (`NET-FW-REQUEST`).

### 5.3 DNS

MyKafka nodes are accessible via internal DNS only. DNS records are managed automatically by the Platform Engineering team.

| Record | Type | Value |
|---|---|---|
| `mykafka-dev-01.internal` | A | 10.1.50.10 |
| `mykafka-stg-01.internal` | A | 10.2.50.10 |
| `mykafka-stg-02.internal` | A | 10.2.50.11 |
| `mykafka-prod-01.internal` | A | 10.3.50.10 |
| `mykafka-prod-02.internal` | A | 10.3.50.11 |
| `mykafka-prod-03.internal` | A | 10.3.50.12 |

---

## 6. Monitoring and Observability

### 6.1 Platform Monitoring

The Platform Engineering team monitors all MyKafka clusters using the following stack:

| Tool | Purpose | Access |
|---|---|---|
| **Prometheus** | Metrics collection | Internal (Platform team) |
| **Grafana** | Dashboards and visualization | All engineering (read-only for cluster dashboards) |
| **PagerDuty** | Alerting and on-call | Platform Engineering |
| **Datadog** | APM and distributed tracing | All engineering |
| **ELK Stack** | Log aggregation | All engineering |

### 6.2 Cluster Health Dashboards

The following Grafana dashboards are available to all engineering teams (read-only):

| Dashboard | ID | Purpose |
|---|---|---|
| MyKafka Cluster Overview | `mk-cluster-001` | Overall cluster health, node status, throughput |
| MyKafka Stream Metrics | `mk-stream-001` | Per-stream metrics (throughput, size, segments) |
| MyKafka Reader Group Lag | `mk-lag-001` | Consumer lag by reader group |
| MyKafka Node Health | `mk-node-001` | Individual node metrics (CPU, memory, disk, network) |

### 6.3 Application-Level Monitoring

Teams are responsible for monitoring their own applications' interaction with MyKafka. Use the `MyKafka Service Dashboard` template (ID: `mykafka-svc-001`) as a starting point.

Required application-level metrics (auto-exposed by the Spring Boot starter):

- Publisher send rate and latency
- Reader consumption rate and latency
- Reader group lag
- Error rates (send failures, deserialization errors, DLS messages)
- Connection health

### 6.4 Alerting Standards

#### Platform-Level Alerts (Managed by Platform Engineering)

| Alert | Condition | Severity | Notification |
|---|---|---|---|
| Node down | Node unreachable for 2 minutes | P1 | PagerDuty + #platform-oncall |
| Disk usage > 80% | Any node | P2 | PagerDuty + #platform-oncall |
| Disk usage > 90% | Any node | P1 | PagerDuty + #platform-oncall |
| Under-replicated segments | Any segment has fewer replicas than configured | P2 | PagerDuty |
| All replicas offline | Any segment has zero available replicas | P1 | PagerDuty + #platform-oncall |
| Schema Registry unavailable | Health check failing for 1 minute | P2 | PagerDuty |

#### Application-Level Alerts (Managed by Application Teams)

See CS-MSG-003, Section 10.3 for required application-level alerts.

---

## 7. Operational Support and Escalation

### 7.1 Support Channels

| Channel | Purpose | Hours | Response Time |
|---|---|---|---|
| **#messaging-platform** | General MyKafka questions, how-to | Business hours | Best effort (same day) |
| **#mykafka-migration** | Migration-specific questions | Business hours | Best effort (same day) |
| **#platform-oncall** | **Urgent production issues** | **24/7** | **15 minutes** |
| **ServiceNow** | Non-urgent requests, provisioning | Business hours | Per SLA (see Section 3.2) |
| **mykafka-support@company.internal** | Email support | Business hours | 1 business day |

### 7.2 Escalation Path

For production incidents involving MyKafka:

```
Level 1: #platform-oncall Slack channel
         → On-call Platform Engineer responds within 15 minutes
         → Basic triage, restarts, configuration checks

Level 2: Platform Engineering Manager (auto-escalated after 30 minutes for P1)
         → Robert Nakamura (primary) / Amy Torres (backup)
         → Advanced troubleshooting, cluster-level interventions

Level 3: VP of Engineering + MyKafka vendor support
         → Engaged for extended outages (> 1 hour) or data loss scenarios
         → Sarah Chen (VP Eng) + MyKafka vendor support portal
```

### 7.3 On-Call Rotation

The Platform Engineering team maintains a 24/7 on-call rotation for MyKafka and other platform services. The current on-call schedule is available at:

- **PagerDuty:** `Platform-Engineering` schedule
- **Slack:** `/pagerduty oncall Platform-Engineering` in any channel
- **Confluence:** Platform Engineering On-Call Handbook

### 7.4 Maintenance Windows

Planned maintenance is performed during the following windows:

| Environment | Window | Notification |
|---|---|---|
| Development | No scheduled window (as needed) | 24 hours via #messaging-platform |
| Staging | Tuesdays 10pm-2am ET | 48 hours via #messaging-platform and email |
| Production | Saturdays 2am-6am ET | 1 week via email + Slack + Change Advisory Board |

Emergency maintenance may be performed outside these windows with VP of Engineering approval.

---

## 8. Disaster Recovery

### 8.1 Backup and Recovery

| Component | Backup Frequency | RPO | RTO |
|---|---|---|---|
| Stream data | Continuous replication | 0 (within replica count) | Minutes (automatic failover) |
| Stream configurations | Daily snapshot to S3 | 24 hours | 1 hour |
| Schema Registry | Daily snapshot to S3 | 24 hours | 30 minutes |
| ACLs and permissions | Real-time to Git | 0 | 15 minutes |

### 8.2 Multi-Zone Deployment

Production MyKafka nodes are deployed across multiple availability zones:

| Node | Availability Zone |
|---|---|
| mykafka-prod-01 | us-east-1a |
| mykafka-prod-02 | us-east-1b |
| mykafka-prod-03 | us-east-1c |

This ensures that the loss of a single availability zone does not result in cluster unavailability.

### 8.3 Cross-Region Recovery

Cross-region disaster recovery is not currently supported for MyKafka. This is on the Platform Engineering roadmap for H2 2025. In the event of a full region failure, the Recovery Time Objective is **4 hours** (manual recovery from backups in an alternate region).

---

## 9. Capacity Planning

### 9.1 Current Cluster Capacity

| Metric | Dev | Staging | Production |
|---|---|---|---|
| Max throughput (messages/s) | 10,000 | 50,000 | 200,000 |
| Max storage per node | 500 GB | 1 TB | 2 TB |
| Max streams | 500 | 1,000 | 5,000 |
| Max segments per stream | 64 | 128 | 256 |

### 9.2 Capacity Review

Platform Engineering conducts quarterly capacity reviews. Teams expecting significant throughput changes (>50% increase) should notify Platform Engineering at least **4 weeks** in advance.

### 9.3 Requesting Additional Capacity

For capacity increases beyond the current allocation, submit a ServiceNow ticket (`MK-CAPACITY-REQUEST`) with:

1. Justification for the increase
2. Expected timeline
3. Projected growth rate
4. Impact if the request is not fulfilled

Capacity increases for production typically require **2-4 weeks** lead time for hardware procurement and configuration.

---

## 10. Compliance and Auditing

### 10.1 Infrastructure Compliance

MyKafka infrastructure is subject to the following compliance requirements:

| Framework | Requirement | Status |
|---|---|---|
| **SOC 2 Type II** | Annual audit of platform controls | Current (audit completed 2024-08) |
| **ISO 27001** | Information security management | Certified (renewal 2025-06) |
| **PCI-DSS** | Cardholder data environment | Applicable for payment streams only |
| **GDPR** | Data protection | Compliant (DPA in place with cloud providers) |

### 10.2 Change Management

All changes to MyKafka infrastructure must follow the organization's Change Management process:

| Change Type | Process | Approval |
|---|---|---|
| Standard (pre-approved) | ServiceNow ticket | Automatic |
| Normal | Change Advisory Board (CAB) review | CAB approval |
| Emergency | Implement first, document within 24 hours | VP of Engineering retroactive |

### 10.3 Access Auditing

All administrative access to MyKafka infrastructure is logged and reviewed:

- Admin API access is logged in the audit trail
- SSH access to MyKafka nodes is restricted to Platform Engineering and logged via jump host
- All access logs are forwarded to the SIEM and retained for 2 years

---

## Appendix A: Quick Reference - Environment Configurations

### Development

```yaml
mykafka:
  connection:
    points: mykafka-dev-01:9100
    service-name: ${SERVICE_NAME}
  security:
    protocol: TLS
    tls:
      enabled: true
      truststore-location: classpath:truststore-dev.jks
      truststore-password: ${TRUSTSTORE_PASSWORD}
    auth:
      type: OAUTH2
      client-id: ${MK_CLIENT_ID}
      client-secret: ${MK_CLIENT_SECRET}
      token-endpoint: https://auth-dev.internal/oauth/token
```

### Staging

```yaml
mykafka:
  connection:
    points: mykafka-stg-01:9100,mykafka-stg-02:9100
    service-name: ${SERVICE_NAME}
  security:
    protocol: TLS
    tls:
      enabled: true
      mutual-tls: true
      keystore-location: ${KEYSTORE_PATH}
      keystore-password: ${KEYSTORE_PASSWORD}
      truststore-location: ${TRUSTSTORE_PATH}
      truststore-password: ${TRUSTSTORE_PASSWORD}
    auth:
      type: OAUTH2
      client-id: ${MK_CLIENT_ID}
      client-secret: ${MK_CLIENT_SECRET}
      token-endpoint: https://auth-stg.internal/oauth/token
```

### Production

```yaml
mykafka:
  connection:
    points: mykafka-prod-01:9100,mykafka-prod-02:9100,mykafka-prod-03:9100
    service-name: ${SERVICE_NAME}
  security:
    protocol: TLS
    tls:
      enabled: true
      mutual-tls: true
      keystore-location: ${KEYSTORE_PATH}
      keystore-password: ${KEYSTORE_PASSWORD}
      truststore-location: ${TRUSTSTORE_PATH}
      truststore-password: ${TRUSTSTORE_PASSWORD}
    auth:
      type: OAUTH2
      client-id: ${MK_CLIENT_ID}
      client-secret: ${MK_CLIENT_SECRET}
      token-endpoint: https://auth.internal/oauth/token
```

---

## Appendix B: Troubleshooting Guide

### Common Issues

| Symptom | Likely Cause | Resolution |
|---|---|---|
| Connection refused on port 9100 | Firewall rule missing | Verify network security groups; submit NET-FW-REQUEST |
| TLS handshake failure | Certificate mismatch or expired cert | Check truststore contains correct CA; verify cert expiry |
| Authentication failure | Invalid service account credentials | Verify client-id/secret; check token endpoint URL |
| "Stream not found" error | Stream not created in this environment | Create via Stream Registry (dev) or ServiceNow (stg/prod) |
| Message rejected (size) | Message exceeds 512KB limit | Implement claim check pattern (see CS-MSG-003 Section 8.2) |
| High reader lag | Slow consumer or insufficient parallelism | Increase consumer instances; check for slow external dependencies |
| Reader group rebalancing frequently | Unstable consumer instances | Increase session timeout; investigate pod restarts |

### Diagnostic Commands

The `mk-cli` tool is available on all engineering workstations for diagnostics:

```bash
# Check cluster health
mk-cli cluster health --env prod

# List streams
mk-cli stream list --env prod

# Describe a stream
mk-cli stream describe orders.order.created --env prod

# Check reader group lag
mk-cli reader-group lag payment-service-process-orders-group --env prod

# Test connectivity
mk-cli ping --env prod

# Produce a test message (dev/staging only)
mk-cli produce --stream test.debug.event --env dev --message '{"test": true}'

# Consume messages (for debugging)
mk-cli consume --stream orders.order.created --env dev --from earliest --limit 10
```

---

## Revision History

| Version | Date | Author | Changes |
|---|---|---|---|
| 2.3 | 2024-10-22 | Infrastructure Team | Updated cluster capacity numbers; added troubleshooting appendix |
| 2.2 | 2024-08-01 | Infrastructure Team | Updated SOC 2 audit status |
| 2.1 | 2024-06-15 | Robert Nakamura | Added multi-AZ deployment details; updated DR section |
| 2.0 | 2024-04-01 | Robert Nakamura | Major revision for MyKafka GA; removed Kafka references |
| 1.1 | 2024-01-15 | Infrastructure Team | Added staging environment (MyKafka pilot) |
| 1.0 | 2023-10-01 | Infrastructure Team | Initial publication (MyKafka dev environment only) |

---

*For infrastructure-related questions, contact Platform Engineering via #messaging-platform or submit a ServiceNow ticket.*

*For urgent production issues, use the #platform-oncall Slack channel (24/7).*
