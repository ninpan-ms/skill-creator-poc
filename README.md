# skill-creator-poc

A proof-of-concept demonstrating how to use [Claude Code's Skill Creator](https://docs.anthropic.com/en/docs/claude-code) to build a custom migration skill — in this case, migrating Java/Spring Boot projects from Apache Kafka to an internal MyKafka platform.

## Repository Structure

```
.
├── skill/              # The generated Claude Code skill
├── eval-results/       # Evaluation outputs from testing the skill
├── dataset/            # Source material used to create the skill
└── README.md
```

### `skill/` — The Migration Skill

The Claude Code skill that guides the migration from Apache Kafka to MyKafka. This is the main artifact produced by the skill-creator.

| File | Description |
|---|---|
| `SKILL.md` | Main skill instructions — 4-step migration workflow (dependencies → config → code → tests), terminology mapping, and 10 common pitfalls |
| `references/api-mapping.md` | Complete class-by-class, method-by-method mapping between Kafka and MyKafka APIs |
| `references/config-mapping.md` | Full `application.yml` property mapping with copy-paste templates for Spring Boot |
| `references/pitfalls-and-lessons.md` | Real-world migration issues and solutions compiled from team experiences |
| `evals/evals.json` | 3 test case definitions with assertions used to validate the skill |

**To use this skill:** Copy the `skill/` directory to `~/.claude/skills/kafka-to-mykafka-migration/` and Claude Code will automatically pick it up when you mention Kafka-to-MyKafka migration.

### `eval-results/` — Evaluation Outputs

Results from running 3 evaluation prompts against the skill. Each eval tests a different migration scenario:

| File | Scenario | Assertions | Result |
|---|---|---|---|
| `eval-1-output.md` | Full Spring Boot migration (order-service with producer, 2 consumers, config, tests) | 13 | 13/13 passed |
| `eval-2-output.md` | Gradle project with multi-topic listener, auto-commit, and @EmbeddedKafka tests | 6 | 6/6 passed |
| `eval-3-output.md` | Q&A about MyKafka terminology (consumer groups, dead letter topics) | 4 | 4/4 passed |

**Total: 23/23 assertions passed (100%)**

### `dataset/` — Source Material

The reference material that was provided to the skill-creator when building the skill. This simulates a real company's internal documentation and codebase:

| Directory | Contents |
|---|---|
| `myKafka-sdk/` | Java SDK source code for the internal MyKafka client library |
| `myKafka-docs/` | Official MyKafka documentation (overview, quickstart, API reference, Spring Boot integration, configuration, error handling, monitoring) |
| `company-wiki/` | Internal wiki pages — migration guide, FAQ, lessons learned, local dev setup, troubleshooting |
| `standards/` | Company engineering standards — messaging standards (CS-MSG-003), migration playbook, coding standards, security policies |
| `sample-app/` | Two sample Spring Boot microservices using Apache Kafka (order-service, notification-service) — the "before" state |
| `expected-output/` | Reference "after" state for the notification-service migration |

## How This Was Built

1. **Provided the dataset** — Pointed the skill-creator at the `dataset/` folder containing MyKafka SDK source, docs, wiki pages, standards, and sample apps
2. **Skill-creator interviewed** — Asked clarifying questions about what MyKafka is, what changes are involved, which build systems to support
3. **Drafted the skill** — Synthesized all reference material into a structured `SKILL.md` with progressive-disclosure reference files
4. **Ran evaluations** — Executed 3 test scenarios in parallel and graded against 23 assertions
5. **All passed first try** — 100% pass rate across all assertions

## Key Design Decisions

- **Progressive disclosure**: The main `SKILL.md` (497 lines) covers the 80% case. Detailed API/config mappings live in `references/` and are loaded on-demand.
- **4-step workflow**: Dependencies → Config → Code → Tests. Order matters because later steps depend on earlier ones.
- **10 common pitfalls**: Compiled from real team migration experiences in the dataset — port changes, auto-commit default flip, header format changes, etc.
- **Both Maven and Gradle**: Templates and examples for both build systems.
