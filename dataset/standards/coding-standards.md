# General Java Coding Standards

| Field | Value |
|---|---|
| **Document Number** | CS-GEN-001 |
| **Version** | 3.2 |
| **Classification** | Internal - Engineering |
| **Approved By** | Sarah Chen, VP of Engineering |
| **Effective Date** | 2023-03-15 |
| **Last Reviewed** | 2024-09-20 |
| **Next Review Date** | 2025-09-20 |
| **Owner** | Engineering Standards Committee (ESC) |
| **Distribution** | All Engineering Teams |

---

## 1. Purpose and Scope

This document establishes mandatory coding standards for all Java-based applications developed within the organization. Compliance with these standards is required for all new development and is strongly encouraged for existing codebases undergoing significant refactoring.

All engineering teams are expected to familiarize themselves with this document. Non-compliance identified during code review must be remediated before merge approval is granted.

> **Note:** Language-specific addenda (e.g., CS-MSG-003 for Messaging, CS-WEB-002 for Web Services) take precedence over this document where conflicts exist. Consult your team's architecture lead if you are unsure which standard applies.

---

## 2. Java Version Requirements

### 2.1 Minimum Version

All new projects **MUST** target **Java 17** or later. Java 17 is the current Long-Term Support (LTS) release endorsed by the Platform Engineering team.

- Java 11 projects are permitted to remain on Java 11 only if a migration plan to Java 17+ has been filed with the ESC (use form ESC-UPGRADE-REQUEST).
- Java 8 is **end-of-life** within the organization. No new deployments targeting Java 8 will be approved. Existing Java 8 services must have an active migration ticket in JIRA.
- Java 21 is approved for use in non-production environments. Production use of Java 21 requires Platform Engineering sign-off (contact #platform-support on Slack).

### 2.2 Language Feature Usage

Teams are encouraged to use modern Java language features where they improve readability and maintainability:

- **Records** - Preferred for immutable data carriers (DTOs, value objects)
- **Sealed classes** - Use for domain models with fixed type hierarchies
- **Pattern matching** (`instanceof`) - Preferred over manual casting
- **Text blocks** - Use for multi-line strings (SQL, JSON templates, etc.)
- **`var` keyword** - Permitted for local variables where the type is obvious from context. Do NOT use `var` when the inferred type is not immediately clear.

```java
// GOOD - type is obvious
var customers = new ArrayList<Customer>();
var name = customer.getName();

// BAD - type is not obvious
var result = service.process(input);
var data = repository.findAll();
```

---

## 3. Naming Conventions

### 3.1 General Rules

| Element | Convention | Example |
|---|---|---|
| Packages | All lowercase, reverse domain | `com.company.orders.service` |
| Classes | PascalCase, noun | `OrderProcessor`, `CustomerRepository` |
| Interfaces | PascalCase, adjective or noun | `Serializable`, `OrderService` |
| Methods | camelCase, verb phrase | `calculateTotal()`, `findByEmail()` |
| Constants | UPPER_SNAKE_CASE | `MAX_RETRY_COUNT`, `DEFAULT_TIMEOUT_MS` |
| Variables | camelCase | `orderCount`, `customerEmail` |
| Type Parameters | Single uppercase letter or descriptive | `T`, `E`, `KeyType` |

### 3.2 Package Structure

All projects must follow the standard package layout:

```
com.company.{domain}.{service-name}
    ├── config/          # Spring configuration classes
    ├── controller/      # REST controllers (web) or entry points
    ├── service/         # Business logic
    ├── repository/      # Data access layer
    ├── model/
    │   ├── entity/      # JPA/persistence entities
    │   ├── dto/         # Data transfer objects
    │   └── event/       # Event/message models
    ├── exception/       # Custom exceptions
    ├── util/            # Utility classes (use sparingly)
    └── messaging/       # Messaging producers/consumers
```

### 3.3 Test Naming

Test classes must be suffixed with `Test` (unit) or `IntegrationTest` (integration):

```java
// Unit test
class OrderServiceTest { ... }

// Integration test
class OrderServiceIntegrationTest { ... }
```

Test methods should follow the pattern: `should_ExpectedBehavior_When_Condition`

```java
@Test
void should_ThrowException_When_OrderNotFound() { ... }

@Test
void should_ReturnDiscountedPrice_When_CustomerIsPremium() { ... }
```

---

## 4. Error Handling

### 4.1 General Principles

- **Never** catch `Exception` or `Throwable` generically unless at an application boundary (e.g., global exception handler).
- **Never** swallow exceptions silently. All caught exceptions must be logged or rethrown.
- Use custom exception hierarchies for domain-specific errors.
- Prefer unchecked exceptions for programming errors; use checked exceptions only for recoverable conditions that the caller is expected to handle.

### 4.2 Structured Logging (Mandatory)

All applications **MUST** use **SLF4J** as the logging facade with **Logback** as the implementation. Direct use of `System.out.println`, `System.err.println`, `java.util.logging`, or Log4j 1.x is prohibited.

```java
// REQUIRED - use SLF4J
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OrderService {
    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    public void processOrder(String orderId) {
        log.info("Processing order started",
            kv("orderId", orderId),
            kv("action", "process_order"));
        try {
            // business logic
        } catch (PaymentException e) {
            log.error("Payment processing failed",
                kv("orderId", orderId),
                kv("errorCode", e.getCode()),
                kv("action", "process_payment"), e);
            throw new OrderProcessingException("Payment failed for order: " + orderId, e);
        }
    }
}
```

### 4.3 Structured Log Format

All log statements producing operational data must use structured key-value pairs. The following fields are mandatory in structured log output:

| Field | Description | Required |
|---|---|---|
| `timestamp` | ISO-8601 format | Auto (Logback) |
| `level` | Log level | Auto (Logback) |
| `service` | Service name | Yes (via config) |
| `traceId` | Distributed trace ID | Yes (via MDC) |
| `spanId` | Span ID | Yes (via MDC) |
| `message` | Human-readable message | Yes |

Use the `net.logstash.logback:logstash-logback-encoder` library for JSON-formatted log output in all deployed environments.

### 4.4 Log Levels

| Level | Usage |
|---|---|
| `ERROR` | Application errors requiring immediate attention. Will trigger alerts. |
| `WARN` | Unexpected conditions that are handled but may indicate problems. |
| `INFO` | Significant business events (order placed, payment processed). |
| `DEBUG` | Detailed diagnostic information. Must NOT be enabled in production by default. |
| `TRACE` | Very fine-grained diagnostic info. Never enable in production. |

---

## 5. Dependency Injection

### 5.1 Framework

**Spring Framework** (via Spring Boot) is the approved dependency injection framework. All new services must use Spring Boot 3.x or later.

Alternative DI frameworks (Guice, Dagger, CDI) require written approval from the Architecture Review Board (ARB). Submit requests via the ARB-EXCEPTION-REQUEST form in ServiceNow.

### 5.2 Injection Style

- **Constructor injection** is required for mandatory dependencies.
- Field injection (`@Autowired` on fields) is **prohibited** in production code. It is permitted in test classes only.
- Setter injection is permitted only for optional dependencies.

```java
// GOOD - Constructor injection
@Service
public class OrderService {
    private final OrderRepository orderRepository;
    private final PaymentGateway paymentGateway;
    private final NotificationService notificationService;

    public OrderService(OrderRepository orderRepository,
                        PaymentGateway paymentGateway,
                        NotificationService notificationService) {
        this.orderRepository = orderRepository;
        this.paymentGateway = paymentGateway;
        this.notificationService = notificationService;
    }
}

// BAD - Field injection
@Service
public class OrderService {
    @Autowired
    private OrderRepository orderRepository;  // DO NOT DO THIS
}
```

### 5.3 Configuration

- Use `@ConfigurationProperties` for externalized configuration. Avoid `@Value` annotations for anything beyond simple single-property injection.
- All configuration classes must be validated using Bean Validation annotations (`@NotNull`, `@Min`, `@Max`, etc.).
- Secrets must **never** be stored in `application.yml` or `application.properties`. Use Vault or the approved secrets management solution (see SEC-POL-012).

---

## 6. Code Documentation

### 6.1 Javadoc Requirements

- All **public** classes and interfaces must have a class-level Javadoc comment.
- All **public** methods must have Javadoc describing parameters, return values, and thrown exceptions.
- Internal/private methods should be self-documenting through clear naming. Javadoc is optional but encouraged for complex logic.

```java
/**
 * Service responsible for processing customer orders.
 *
 * <p>This service coordinates between the inventory, payment, and
 * notification subsystems to fulfill a customer order.</p>
 *
 * @author Orders Team
 * @since 2.1.0
 * @see PaymentGateway
 * @see InventoryService
 */
@Service
public class OrderService {

    /**
     * Processes a new order for the specified customer.
     *
     * @param customerId the unique identifier of the customer placing the order
     * @param orderRequest the order details including line items and shipping info
     * @return the created order with assigned order ID and status
     * @throws CustomerNotFoundException if the customer ID does not exist
     * @throws InsufficientInventoryException if any line item cannot be fulfilled
     * @throws PaymentDeclinedException if the payment authorization fails
     */
    public Order processOrder(String customerId, OrderRequest orderRequest) {
        // ...
    }
}
```

### 6.2 README Requirements

Every repository must contain a `README.md` with the following sections at minimum:

1. Service name and brief description
2. Team ownership and contact info
3. Prerequisites for local development
4. How to build and run locally
5. How to run tests
6. API documentation link (if applicable)
7. Link to runbook in Confluence

### 6.3 Architecture Decision Records (ADRs)

Significant technical decisions must be documented as ADRs in the repository's `docs/adr/` directory. Use the template provided in the [ADR Template Confluence Page](https://confluence.internal/display/ENG/ADR+Template).

---

## 7. Code Quality and Static Analysis

### 7.1 Required Tools

All projects must integrate the following into their CI/CD pipeline:

| Tool | Purpose | Required Gate |
|---|---|---|
| **SonarQube** | Static analysis | Quality Gate must pass |
| **SpotBugs** | Bug pattern detection | Zero high-priority bugs |
| **Checkstyle** | Style enforcement | Zero violations (company config) |
| **JaCoCo** | Code coverage | Minimum 80% line coverage |
| **OWASP Dependency Check** | Vulnerability scanning | No critical/high CVEs |

### 7.2 Code Review Requirements

- All changes require at least **one** approving review from a team member.
- Changes affecting shared libraries, APIs, or infrastructure require an additional review from the owning platform team.
- The PR author must not merge their own PR (four-eyes principle).

---

## 8. Dependency Management

### 8.1 Build Tool

**Gradle** (Kotlin DSL preferred) or **Maven** are the approved build tools. All new projects should default to Gradle unless there is a specific reason to use Maven (document the reason in the project's ADR).

### 8.2 Dependency Versioning

- Use the company BOM (Bill of Materials) published by Platform Engineering: `com.company.platform:platform-bom`
- Do not override BOM-managed dependency versions without documented justification.
- All dependencies must be from approved artifact repositories (Artifactory). Public Maven Central access is proxied through Artifactory.

### 8.3 Prohibited Dependencies

The following dependencies are prohibited in new projects:

| Dependency | Reason | Alternative |
|---|---|---|
| Apache Commons Lang 2.x | End of life | Commons Lang 3.x |
| Joda-Time | Superseded | `java.time` API |
| Log4j 1.x | Security vulnerabilities | SLF4J + Logback |
| JUnit 4 | Legacy | JUnit 5 |
| Guava (full) | Large footprint, conflicts | Use targeted libraries or JDK equivalents |

---

## 9. Compliance and Exceptions

### 9.1 Exception Process

Teams unable to comply with any section of this standard must file an exception request using the **ESC-EXCEPTION** form in ServiceNow. Exceptions are reviewed monthly by the Engineering Standards Committee.

Approved exceptions are valid for a maximum of **6 months** and must be renewed if the non-compliance persists.

### 9.2 Enforcement

- Automated enforcement is implemented via CI/CD pipeline gates where possible.
- Manual compliance checks are performed during quarterly architecture reviews.
- Persistent non-compliance will be escalated to the VP of Engineering.

---

## Revision History

| Version | Date | Author | Changes |
|---|---|---|---|
| 3.2 | 2024-09-20 | Platform Engineering | Updated Java 21 guidance, added record/sealed class recommendations |
| 3.1 | 2024-03-10 | Platform Engineering | Added structured logging requirements |
| 3.0 | 2023-03-15 | Sarah Chen | Major revision - Java 17 mandate, Spring Boot 3.x requirement |
| 2.4 | 2022-08-01 | Engineering Standards Committee | Added SonarQube quality gate requirements |
| 2.3 | 2022-01-15 | Mike Rodriguez | Updated dependency prohibitions list |
| 2.0 | 2021-06-01 | Sarah Chen | Java 11 mandate (superseded) |
| 1.0 | 2019-11-01 | Engineering Standards Committee | Initial publication |

---

*For questions regarding this standard, contact the Engineering Standards Committee at esc@company.internal or via the #engineering-standards Slack channel.*
