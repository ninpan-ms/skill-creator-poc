# Security and Compliance Policy for Messaging Systems

| Field | Value |
|---|---|
| **Document Number** | SEC-POL-012 |
| **Version** | 4.1 |
| **Classification** | Internal - Confidential |
| **Approved By** | Dr. Priya Sharma, CISO |
| **Co-Approved By** | David Kim, Chief Compliance Officer |
| **Effective Date** | 2022-01-01 |
| **Last Reviewed** | 2024-08-12 |
| **Next Review Date** | 2025-02-12 |
| **Owner** | Information Security Office (ISO) |
| **Distribution** | All Engineering Teams, Compliance, Legal |
| **Compliance Frameworks** | SOC 2 Type II, ISO 27001:2022, GDPR, PCI-DSS |

---

## 1. Purpose

This policy establishes mandatory security and compliance requirements for all messaging and event streaming systems operated within the organization. It applies to both Apache Kafka (legacy) and MyKafka (current standard) deployments, as well as any third-party messaging integrations.

Failure to comply with this policy may result in disciplinary action up to and including termination, and may expose the organization to significant regulatory penalties.

> This policy is reviewed semi-annually by the Information Security Office in coordination with the Legal and Compliance departments. All personnel are required to acknowledge receipt and understanding of this policy annually via the compliance training portal.

---

## 2. Scope

This policy applies to:

- All messaging infrastructure (MyKafka clusters, legacy Kafka clusters, message queues)
- All applications that produce or consume messages
- All data transmitted via messaging systems, regardless of classification
- All environments (development, staging, production)
- All personnel (employees, contractors, third-party vendors)

---

## 3. Transport Layer Security (TLS)

### 3.1 Encryption in Transit

All messaging communications **MUST** use TLS encryption. Plaintext connections are **prohibited** in all environments, including development.

| Requirement | Specification |
|---|---|
| Minimum TLS Version | TLS 1.2 |
| Preferred TLS Version | TLS 1.3 |
| Cipher Suites | Per NIST SP 800-52 Rev. 2 guidelines |
| Certificate Authority | Internal PKI (certificates issued by corp-ca.internal) |
| Certificate Rotation | Minimum every 90 days (automated via cert-manager) |

### 3.2 Mutual TLS (mTLS)

**Production** environments require mutual TLS (mTLS) for all messaging connections. Both the client and the server must present valid certificates.

Staging environments should use mTLS where possible. Development environments may use one-way TLS with client certificate authentication.

### 3.3 Implementation

For MyKafka connections:

```yaml
# application.yml
mykafka:
  security:
    protocol: TLS
    tls:
      enabled: true
      keystore-location: ${KEYSTORE_PATH}
      keystore-password: ${KEYSTORE_PASSWORD}
      truststore-location: ${TRUSTSTORE_PATH}
      truststore-password: ${TRUSTSTORE_PASSWORD}
      mutual-tls: true  # Required for production
```

> **AUDIT FINDING (2024-Q2):** Internal audit identified 3 services in the staging environment communicating over plaintext. These have been remediated (AUDIT-2024-0234). All teams must verify their TLS configuration as part of their quarterly security review.

---

## 4. Authentication and Authorization

### 4.1 Service Account Authentication

All messaging clients **MUST** authenticate using **service accounts** managed through the corporate Identity Provider (IdP).

**The following are explicitly prohibited:**

- Static API keys or tokens hardcoded in configuration files
- Shared credentials across services or environments
- Personal user accounts used for service-to-service communication
- Static tokens in any environment, including development

### 4.2 Service Account Provisioning

Service accounts are provisioned via ServiceNow (form: `SEC-SVC-ACCOUNT-REQUEST`). Each service account must:

1. Be scoped to a single service and environment
2. Have permissions limited to the minimum necessary (least privilege)
3. Have an identified owner (team, not individual)
4. Be reviewed quarterly

### 4.3 Authorization Model

MyKafka uses stream-level Access Control Lists (ACLs). Permissions are granted per-stream:

| Permission | Description |
|---|---|
| `PUBLISH` | Produce messages to a stream |
| `READ` | Consume messages from a stream |
| `MANAGE` | Create/modify stream configuration |
| `ADMIN` | Full control (Platform Engineering only) |

Authorization requests must be submitted through the Stream Registry portal. Cross-domain stream access requires approval from both the owning team and the consuming team's managers.

### 4.4 Token Management

For MyKafka OAuth2 integration:

- Access tokens must have a maximum lifetime of **1 hour**
- Refresh tokens must have a maximum lifetime of **24 hours**
- Token storage must use the approved secrets management solution (HashiCorp Vault)
- Tokens must **never** be logged, even at DEBUG level

---

## 5. Data Protection

### 5.1 Data Classification for Messaging

All message streams must be classified according to the corporate data classification policy (DCP-001):

| Classification | Description | Messaging Requirements |
|---|---|---|
| **Public** | Non-sensitive, publicly available data | TLS required |
| **Internal** | Internal business data | TLS + service auth |
| **Confidential** | Sensitive business data, customer data | TLS + service auth + access logging |
| **Restricted** | PII, financial data, health data | TLS + service auth + access logging + payload encryption |

### 5.2 PII in Message Headers

**Personally Identifiable Information (PII) must NEVER be included in message headers.**

Message headers are:
- Logged in plaintext by monitoring and debugging tools
- Visible in MyKafka Admin UI to all authenticated users
- Not covered by payload-level encryption
- Retained in platform logs beyond message retention periods

Examples of **prohibited** header content:
- Customer names, email addresses, phone numbers
- Social Security numbers, national ID numbers
- Financial account numbers
- IP addresses associated with identified individuals
- Any data that could directly or indirectly identify a natural person

If you need to correlate a message with a specific individual, use an opaque identifier (e.g., internal customer ID) in the header and store the PII mapping in a secured database.

### 5.3 Payload Encryption for Restricted Data

Streams carrying **Restricted** data (PII, financial data, health information) **MUST** implement payload-level encryption in addition to transport-level TLS.

| Requirement | Specification |
|---|---|
| Algorithm | AES-256-GCM |
| Key Management | AWS KMS or HashiCorp Vault Transit engine |
| Key Rotation | Every 90 days (automated) |
| Key Access | Scoped per service and per stream |

Implementation using MyKafka SDK:

```java
MkEncryptionConfig encryption = MkEncryptionConfig.builder()
    .algorithm(MkEncryption.AES_256_GCM)
    .keyProvider(vaultKeyProvider)
    .keyId("orders/pii-encryption-key")
    .build();

MkProducerConfig config = MkProducerConfig.builder()
    .stream("customers.customer-profile.updated")
    .encryption(encryption)
    .build();
```

### 5.4 Data Masking

When Restricted data must be included in messages for legitimate business purposes, apply data masking or tokenization where full-fidelity data is not required. For example:

- Credit card numbers: Show only last 4 digits (`****-****-****-1234`)
- Email addresses: Tokenize or hash
- Names: Include only when absolutely necessary for the consuming service's function

---

## 6. Audit Logging

### 6.1 Requirements

All messaging operations must generate audit logs. The following events must be captured:

| Event | Required Fields |
|---|---|
| Message Published | timestamp, service-id, stream, message-id, correlation-id, data-classification |
| Message Consumed | timestamp, service-id, stream, reader-group, message-id, correlation-id |
| Stream Created | timestamp, requestor, stream-name, configuration |
| ACL Modified | timestamp, requestor, target-stream, permission-change |
| Authentication Failure | timestamp, source-ip, service-id-attempted, failure-reason |

### 6.2 Audit Log Retention

Audit logs must be retained according to the following schedule:

| Category | Retention Period |
|---|---|
| Authentication and authorization events | 2 years |
| Message production/consumption events | 1 year |
| Stream administrative actions | 5 years |
| Compliance-relevant events | 7 years |

### 6.3 Audit Log Protection

- Audit logs must be immutable (write-once storage)
- Audit logs must be stored in a separate system from operational logs
- Access to audit logs requires approval from the CISO or delegate
- Audit logs are forwarded to the SIEM (Splunk) in real-time

---

## 7. Data Retention

### 7.1 Message Retention Policies

Message retention on streams must comply with the following limits:

| Stream Classification | Maximum Retention | Minimum Retention |
|---|---|---|
| Standard (non-compliance) | **30 days** | 24 hours |
| Financial/regulatory data | **7 years** | 7 years |
| PII streams | **30 days** | As required by business need |
| Audit event streams | **7 years** | 7 years |

### 7.2 Retention Configuration

Stream retention is configured at the stream level. The platform enforces maximum retention limits; streams cannot be configured to exceed the maximums listed above.

```java
MkStreamConfig streamConfig = MkStreamConfig.builder()
    .name("orders.order.created")
    .retentionPeriod(Duration.ofDays(14))  // Must not exceed 30 days
    .build();
```

### 7.3 Long-Term Archival

For data that must be retained beyond 30 days for regulatory purposes:

1. Configure the stream with the 30-day retention limit
2. Implement an archival consumer that writes messages to long-term storage (S3 Glacier)
3. Archival storage must maintain the same encryption and access controls as the original stream

---

## 8. GDPR and Privacy Compliance

### 8.1 Right to Erasure (Right to be Forgotten)

Systems must support the deletion or anonymization of personal data within messaging systems in compliance with GDPR Article 17.

**Requirements:**

- All services must be able to respond to data subject deletion requests within **30 days**
- Messages containing PII in active streams must be either deleted or anonymized
- Archived messages must be identifiable and deletable by data subject

### 8.2 Implementation Approaches

The following approaches are approved for GDPR message erasure:

1. **Crypto-shredding** (Preferred) - Encrypt PII with a per-subject key. To "delete" data, destroy the encryption key, rendering all messages containing that subject's data unreadable.

2. **Tombstone Messages** - Publish a tombstone (null-payload) message with the subject's key, combined with log compaction.

3. **Stream Rewriting** - Create a new stream with the subject's data removed/anonymized. This is the most resource-intensive approach and should be used only as a last resort.

### 8.3 GDPR Data Processing Records

All streams containing personal data must be registered in the Data Processing Registry (DPR) maintained by the Privacy Office. Registration must include:

- Legal basis for processing
- Categories of personal data
- Data subjects affected
- Recipients of the data
- Planned retention period
- Technical and organizational security measures

---

## 9. Compliance Framework References

### 9.1 SOC 2 Type II

This policy supports the following SOC 2 Trust Service Criteria:

| Criteria | Section(s) |
|---|---|
| CC6.1 - Logical and Physical Access Controls | Sections 4, 5 |
| CC6.6 - Security Measures Against External Threats | Section 3 |
| CC6.7 - Restricting Transmission of Data | Sections 3, 5 |
| CC7.2 - Monitoring of System Components | Section 6 |
| CC8.1 - Change Management | Section 4.3 |

### 9.2 ISO 27001:2022

This policy implements controls from the following ISO 27001:2022 Annex A domains:

| Control | Description | Section(s) |
|---|---|---|
| A.8.24 | Use of cryptography | Sections 3, 5.3 |
| A.8.25 | Secure development life cycle | Section 4 |
| A.5.33 | Protection of records | Sections 6, 7 |
| A.5.34 | Privacy and protection of PII | Sections 5, 8 |
| A.8.15 | Logging | Section 6 |
| A.8.16 | Monitoring activities | Section 6 |

### 9.3 PCI-DSS

For streams carrying payment card data, additional PCI-DSS requirements apply. Refer to the supplementary document SEC-POL-012A (PCI-DSS Addendum for Messaging).

---

## 10. Incident Response

### 10.1 Security Incident Reporting

Any suspected security incident involving messaging systems must be reported immediately:

1. **Slack:** #security-incidents (24/7 monitoring)
2. **Email:** security-incidents@company.internal
3. **Phone:** Security Operations Center (SOC) hotline: ext. 9-1-1

### 10.2 Incident Severity Classification

| Severity | Description | Response Time |
|---|---|---|
| **P1 - Critical** | Active data breach, unauthorized access to Restricted data | 15 minutes |
| **P2 - High** | Potential data exposure, authentication bypass | 1 hour |
| **P3 - Medium** | Policy violation, misconfiguration | 4 hours |
| **P4 - Low** | Minor compliance deviation | Next business day |

---

## 11. Exceptions

Exceptions to this policy are granted only in extraordinary circumstances and require approval from:

1. The requesting team's Engineering Director
2. The Information Security Office (CISO or delegate)
3. The Chief Compliance Officer (for regulatory requirements)

Exceptions must be documented in ServiceNow (form: `SEC-EXCEPTION-REQUEST`) and are valid for a maximum of **90 days**. No exception may be granted that would result in a violation of applicable law or regulation.

---

## 12. Non-Compliance

### 12.1 Automated Enforcement

The Platform Engineering team maintains automated policy enforcement that will:

- Block deployment of services with known TLS misconfigurations
- Reject stream creation requests that violate naming or retention policies
- Alert on unauthorized access attempts

### 12.2 Consequences of Non-Compliance

| Occurrence | Action |
|---|---|
| First | Written notification and remediation timeline (14 days) |
| Second | Escalation to Engineering Director and mandatory compliance training |
| Third | Escalation to VP of Engineering and CISO |
| Willful | Immediate escalation to CISO and HR |

---

## Revision History

| Version | Date | Author | Changes |
|---|---|---|---|
| 4.1 | 2024-08-12 | Priya Sharma | Added MyKafka-specific configuration examples; updated TLS requirements |
| 4.0 | 2024-01-15 | Priya Sharma | Major revision for ISO 27001:2022 alignment |
| 3.2 | 2023-06-01 | Security Team | Added GDPR crypto-shredding guidance |
| 3.1 | 2023-01-20 | Security Team | Updated SOC 2 mappings |
| 3.0 | 2022-06-15 | Priya Sharma | Added PCI-DSS addendum reference |
| 2.0 | 2022-01-01 | David Kim, Priya Sharma | Complete rewrite for new compliance framework |
| 1.0 | 2020-03-01 | Security Team | Initial publication |

---

*This document is CONFIDENTIAL and intended for internal use only. Unauthorized distribution is prohibited.*

*For questions regarding this policy, contact the Information Security Office at iso@company.internal or via the #infosec Slack channel.*

*For compliance-specific questions, contact the Compliance team at compliance@company.internal.*
