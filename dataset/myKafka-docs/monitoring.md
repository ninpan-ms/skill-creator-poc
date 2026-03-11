# MyKafka Monitoring & Metrics Guide

**Last Updated:** 2024-03-18
**Owner:** Platform Engineering / SRE Team

---

## Overview

MyKafka clients emit metrics via Micrometer, which integrates with Prometheus, Datadog,
and other monitoring systems. This guide covers how to set up monitoring for your
MyKafka-based services.

**TL;DR:** If you're using Spring Boot with the `mykafka-spring-boot-starter`, metrics
are auto-configured. Just make sure you have the Prometheus actuator endpoint enabled and
import our standard dashboard.

Internal Grafana dashboard: **https://grafana.internal.company.com/d/mykafka-overview**

---

## Built-in Client Metrics

### Publisher Metrics

| Metric Name | Type | Labels | Description |
|---|---|---|---|
| `mykafka.publisher.messages.total` | counter | `stream`, `partition` | Total messages published |
| `mykafka.publisher.bytes.total` | counter | `stream` | Total bytes published |
| `mykafka.publisher.errors.total` | counter | `stream`, `error_type` | Total publish errors |
| `mykafka.publisher.latency` | histogram | `stream` | End-to-end publish latency (ms) |
| `mykafka.publisher.batch.size` | histogram | `stream` | Messages per batch |
| `mykafka.publisher.buffer.available.bytes` | gauge | | Available buffer memory |
| `mykafka.publisher.buffer.total.bytes` | gauge | | Total buffer memory |
| `mykafka.publisher.inflight.requests` | gauge | | Number of in-flight requests |
| `mykafka.publisher.retry.total` | counter | `stream` | Total retries |
| `mykafka.publisher.connection.count` | gauge | | Active connections to cluster |

### Reader Metrics

| Metric Name | Type | Labels | Description |
|---|---|---|---|
| `mykafka.reader.messages.total` | counter | `stream`, `partition`, `group` | Total messages read |
| `mykafka.reader.bytes.total` | counter | `stream`, `group` | Total bytes read |
| `mykafka.reader.errors.total` | counter | `stream`, `group`, `error_type` | Total read errors |
| `mykafka.reader.latency` | histogram | `stream`, `group` | readBatch() latency (ms) |
| `mykafka.reader.lag` | gauge | `stream`, `partition`, `group` | Current reader lag (messages behind latest) |
| `mykafka.reader.commit.latency` | histogram | `group` | Position commit latency (ms) |
| `mykafka.reader.commit.errors.total` | counter | `group` | Total commit errors |
| `mykafka.reader.reassignment.total` | counter | `group` | Total reassignment events |
| `mykafka.reader.assigned.partitions` | gauge | `group` | Number of partitions assigned |
| `mykafka.reader.session.heartbeat.latency` | histogram | `group` | Heartbeat latency (ms) |
| `mykafka.reader.last.readbatch.messages` | gauge | `group` | Messages in last readBatch() |

### Custom Metric Prefix

You can change the metric prefix via config:

```java
StreamConfig.builder()
    .metricPrefix("myapp.mykafka")  // default is "mykafka"
    // ...
```

This changes all metric names from `mykafka.*` to `myapp.mykafka.*`.

---

## Prometheus Integration

### Spring Boot (Recommended)

If you're using `mykafka-spring-boot-starter` with Spring Boot Actuator and the Prometheus
dependency, metrics are automatically exported. No additional configuration needed.

```xml
<!-- pom.xml -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-registry-prometheus</artifactId>
</dependency>
```

```yaml
# application.yml
management:
  endpoints:
    web:
      exposure:
        include: prometheus, health
  metrics:
    export:
      prometheus:
        enabled: true
```

Metrics will be available at `/actuator/prometheus`.

### Standalone (Non-Spring)

Register a `MeterRegistry` before creating your publisher/reader:

```java
PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);

StreamConfig config = StreamConfig.builder()
    .meterRegistry(registry)
    // ...
    .build();
```

---

## Grafana Dashboards

### Standard MyKafka Dashboard

We maintain a standard Grafana dashboard for MyKafka monitoring:

**URL:** https://grafana.internal.company.com/d/mykafka-overview

This dashboard includes:
- Publisher throughput (messages/sec, bytes/sec)
- Reader lag per partition
- Error rates
- Latency percentiles (p50, p95, p99)
- Reassignment events
- Buffer utilization

To use it for your service, set the `service` variable to your application name in the
dashboard dropdown.

### Import Dashboard JSON

If you want to create a custom dashboard or can't access the internal instance, here's the
dashboard JSON you can import:

```json
{
  "dashboard": {
    "title": "MyKafka Service Dashboard",
    "uid": "mykafka-custom",
    "version": 1,
    "timezone": "browser",
    "panels": [
      {
        "title": "Publisher Throughput (msg/sec)",
        "type": "timeseries",
        "gridPos": { "h": 8, "w": 12, "x": 0, "y": 0 },
        "targets": [
          {
            "expr": "rate(mykafka_publisher_messages_total{service=\"$service\"}[5m])",
            "legendFormat": "{{stream}} - {{partition}}"
          }
        ],
        "fieldConfig": {
          "defaults": {
            "unit": "msg/s"
          }
        }
      },
      {
        "title": "Reader Lag",
        "type": "timeseries",
        "gridPos": { "h": 8, "w": 12, "x": 12, "y": 0 },
        "targets": [
          {
            "expr": "mykafka_reader_lag{service=\"$service\", group=\"$group\"}",
            "legendFormat": "{{stream}}:{{partition}}"
          }
        ],
        "fieldConfig": {
          "defaults": {
            "unit": "short",
            "thresholds": {
              "steps": [
                { "value": 0, "color": "green" },
                { "value": 1000, "color": "yellow" },
                { "value": 10000, "color": "red" }
              ]
            }
          }
        }
      },
      {
        "title": "Publish Latency (p95)",
        "type": "timeseries",
        "gridPos": { "h": 8, "w": 12, "x": 0, "y": 8 },
        "targets": [
          {
            "expr": "histogram_quantile(0.95, rate(mykafka_publisher_latency_bucket{service=\"$service\"}[5m]))",
            "legendFormat": "p95 - {{stream}}"
          },
          {
            "expr": "histogram_quantile(0.99, rate(mykafka_publisher_latency_bucket{service=\"$service\"}[5m]))",
            "legendFormat": "p99 - {{stream}}"
          }
        ],
        "fieldConfig": {
          "defaults": {
            "unit": "ms"
          }
        }
      },
      {
        "title": "Error Rate",
        "type": "timeseries",
        "gridPos": { "h": 8, "w": 12, "x": 12, "y": 8 },
        "targets": [
          {
            "expr": "rate(mykafka_publisher_errors_total{service=\"$service\"}[5m])",
            "legendFormat": "publish - {{error_type}}"
          },
          {
            "expr": "rate(mykafka_reader_errors_total{service=\"$service\"}[5m])",
            "legendFormat": "read - {{error_type}}"
          }
        ],
        "fieldConfig": {
          "defaults": {
            "unit": "errors/s"
          }
        }
      },
      {
        "title": "Reader Group Reassignments",
        "type": "stat",
        "gridPos": { "h": 4, "w": 6, "x": 0, "y": 16 },
        "targets": [
          {
            "expr": "increase(mykafka_reader_reassignment_total{service=\"$service\"}[1h])",
            "legendFormat": "{{group}}"
          }
        ],
        "fieldConfig": {
          "defaults": {
            "thresholds": {
              "steps": [
                { "value": 0, "color": "green" },
                { "value": 5, "color": "yellow" },
                { "value": 20, "color": "red" }
              ]
            }
          }
        }
      },
      {
        "title": "Publisher Buffer Utilization",
        "type": "gauge",
        "gridPos": { "h": 4, "w": 6, "x": 6, "y": 16 },
        "targets": [
          {
            "expr": "1 - (mykafka_publisher_buffer_available_bytes{service=\"$service\"} / mykafka_publisher_buffer_total_bytes{service=\"$service\"})",
            "legendFormat": "buffer used %"
          }
        ],
        "fieldConfig": {
          "defaults": {
            "unit": "percentunit",
            "min": 0,
            "max": 1,
            "thresholds": {
              "steps": [
                { "value": 0, "color": "green" },
                { "value": 0.7, "color": "yellow" },
                { "value": 0.9, "color": "red" }
              ]
            }
          }
        }
      }
    ],
    "templating": {
      "list": [
        {
          "name": "service",
          "type": "query",
          "query": "label_values(mykafka_publisher_messages_total, service)",
          "refresh": 1
        },
        {
          "name": "group",
          "type": "query",
          "query": "label_values(mykafka_reader_lag{service=\"$service\"}, group)",
          "refresh": 1
        }
      ]
    },
    "time": {
      "from": "now-1h",
      "to": "now"
    }
  }
}
```

---

## Key Metrics to Monitor

### Must-Have Alerts

These are the alerts we recommend every team sets up. The SRE team has Terraform modules
for these if you're using our infra templates.

#### 1. Reader Lag

```yaml
# Prometheus alert rule
- alert: MyKafkaReaderLagHigh
  expr: mykafka_reader_lag > 10000
  for: 5m
  labels:
    severity: warning
  annotations:
    summary: "MyKafka reader lag is high"
    description: "Reader group {{ $labels.group }} on stream {{ $labels.stream }} partition {{ $labels.partition }} has lag of {{ $value }}"

- alert: MyKafkaReaderLagCritical
  expr: mykafka_reader_lag > 100000
  for: 5m
  labels:
    severity: critical
  annotations:
    summary: "MyKafka reader lag is critical"
    description: "Reader group {{ $labels.group }} has critical lag. Messages may be expiring before being read."
```

#### 2. Publish Error Rate

```yaml
- alert: MyKafkaPublishErrorRate
  expr: rate(mykafka_publisher_errors_total[5m]) > 0.1
  for: 2m
  labels:
    severity: warning
  annotations:
    summary: "MyKafka publish errors detected"
    description: "Service {{ $labels.service }} is experiencing publish errors on stream {{ $labels.stream }}"
```

#### 3. Frequent Reassignments

```yaml
- alert: MyKafkaFrequentReassignments
  expr: increase(mykafka_reader_reassignment_total[15m]) > 5
  for: 0m
  labels:
    severity: warning
  annotations:
    summary: "Frequent MyKafka reader group reassignments"
    description: "Reader group {{ $labels.group }} has had {{ $value }} reassignments in 15 minutes. Possible session timeout issues."
```

#### 4. Dead Letter Stream Messages

```yaml
- alert: MyKafkaDeadLetterMessages
  expr: rate(mk_error_handler_dead_letter_total[5m]) > 0
  for: 1m
  labels:
    severity: warning
  annotations:
    summary: "Messages being sent to dead letter stream"
    description: "Service {{ $labels.service }} is sending messages to the dead letter stream"
```

<!-- TODO: add alert for buffer utilization. I've seen at least 2 incidents where publishers
     ran out of buffer memory and nobody noticed until messages started dropping. - @rkim -->

---

## Logging

### Structured Logging

The MyKafka SDK uses SLF4J for logging. We recommend enabling structured logging with
MDC context:

```java
// The SDK automatically adds these MDC fields during processing:
// - mykafka.stream
// - mykafka.partition
// - mykafka.position
// - mykafka.group

// In your logback config:
```

```xml
<!-- logback-spring.xml -->
<appender name="JSON" class="net.logstash.logback.appender.LogstashTcpSocketAppender">
    <destination>logstash.internal.company.com:5044</destination>
    <encoder class="net.logstash.logback.encoder.LogstashEncoder">
        <includeMdcKeyName>mykafka.stream</includeMdcKeyName>
        <includeMdcKeyName>mykafka.partition</includeMdcKeyName>
        <includeMdcKeyName>mykafka.position</includeMdcKeyName>
        <includeMdcKeyName>mykafka.group</includeMdcKeyName>
    </encoder>
</appender>
```

### Debug Logging

To enable debug logging for MyKafka (useful for troubleshooting):

```yaml
# application.yml
logging:
  level:
    com.company.mykafka: DEBUG
    # Warning: TRACE level is VERY verbose, only use in dev
    # com.company.mykafka: TRACE
```

---

## Health Checks

### Spring Boot Health Indicator

The `mykafka-spring-boot-starter` includes a health indicator that checks:
- Connection to the cluster
- Auth token validity
- Reader group status (if readers are active)

```yaml
# application.yml
management:
  health:
    mykafka:
      enabled: true
```

Health endpoint output:

```json
{
  "status": "UP",
  "components": {
    "myKafka": {
      "status": "UP",
      "details": {
        "cluster": "mykafka-prod.internal.company.com:9100",
        "connected": true,
        "authValid": true,
        "readerGroups": {
          "order-processor": {
            "status": "STABLE",
            "assignedPartitions": 6,
            "totalLag": 42
          }
        }
      }
    }
  }
}
```

---

## Cluster-Side Monitoring

The MyKafka cluster itself exposes metrics that the SRE team monitors. You generally don't
need to worry about these, but they're available if you need them:

- Cluster dashboard: https://grafana.internal.company.com/d/mykafka-cluster
- Node health: https://grafana.internal.company.com/d/mykafka-nodes
- Stream throughput: https://grafana.internal.company.com/d/mykafka-streams

If you suspect a cluster-side issue, check the #mykafka-ops channel on Slack or page the
SRE team via PagerDuty (escalation policy: "MyKafka Platform").

---

## Troubleshooting with Metrics

| Issue | Metrics to Check | What to Look For |
|---|---|---|
| Messages not being consumed | `mykafka.reader.lag` | Lag increasing over time |
| Publish timeouts | `mykafka.publisher.latency`, `mykafka.publisher.buffer.available.bytes` | High latency, low buffer |
| Frequent rebalancing | `mykafka.reader.reassignment.total` | Spikes in reassignment events |
| Messages going to DLS | `mk.error.handler.dead_letter.total` | Non-zero and increasing |
| Auth issues | `mykafka.publisher.errors.total` with `error_type=auth` | Auth error spikes |

---

*For monitoring questions, reach out to #sre-support or #mykafka-support on Slack.
The SRE team has office hours every Tuesday 2-3pm PT for monitoring setup help.*
