# Tech Leads Meeting Notes - Q3 2024 (Kafka Migration Focus)

**Recurring meeting:** Every other Thursday, 10:00-11:00 AM PT
**Zoom:** [link](https://zoom.internal.company.com/j/987654321)
**Attendees:** Tech leads + EMs from all product teams, Platform Engineering, SRE

---

## September 5, 2024

**Attendees:** James T. (Platform), Rachel W. (Platform), Kevin O. (SRE), Dave C. (Payments), Sarah M. (Order Processing), Tom N. (Inventory), Lisa P. (Search), Mike R. (Notifications), Priya S. (User Service), Andy K. (Shipping), Jennifer L. (VP Eng - joined for first 20 min)

### Migration Status Update

**James** walked through the migration tracker dashboard. Current status:

| Team | Service | Tier | Status | ETA |
|------|---------|------|--------|-----|
| Payments | checkout-payment-processor | 1 | **DONE** | ~~Sept~~ Completed Aug 28 |
| Search | search-indexer | 1 | **DONE** | Completed Aug 15 |
| Order Processing | order-processing-service | 1 | In Progress | Oct 15 |
| Notifications | notification-dispatcher | 1 | In Progress | Oct 30 |
| Inventory | inventory-events-service | 1 | Planning | Nov 15 |
| User Service | user-events-publisher | 2 | Not Started | Q1 2025 |
| Shipping | shipping-tracker | 2 | Not Started | Q1 2025 |
| Shipping | label-generator | 3 | Not Started | TBD |
| Analytics | event-collector | 2 | Blocked (Streams) | TBD |
| Analytics | metrics-aggregator | 2 | Blocked (Streams) | TBD |
| Recommendations | reco-pipeline | 2 | Not Started | TBD |

2 out of 11 services done. Not great.

### Deadline Extension Discussion

**Jennifer** (VP Eng) opened by acknowledging the original Q3 deadline was aggressive. Several teams pushed back:

- **Tom** (Inventory): "We haven't even started. We've been dealing with the holiday prep freeze and our team lost two engineers last month. Q3 is not happening for us."
- **Andy** (Shipping): "Same situation. We're understaffed and shipping-tracker has a Kafka Streams dependency. Are we just supposed to rewrite that?"
- **Mike** (Notifications): "We're making progress but the auth setup took way longer than expected. The service account provisioning needs to be faster."
- **Priya** (User Service): "We were told this would take 2 sprints. Dave's write-up says it took 6 weeks. We need to reset expectations."

**Jennifer** agreed to extend deadlines. New timeline:
- **Tier 1:** End of Q4 2024 (Dec 31)
- **Tier 2:** End of Q1 2025 (Mar 31)
- **Tier 3:** Best effort, by end of Q2 2025

**Dave** pointed out that the Payments migration WOULD have been faster if they'd known about the gotchas ahead of time. Suggested a "migration playbook" with lessons learned from early adopters.

**James** committed to publishing a migration playbook by Sept 20. (**ACTION ITEM: @james.thompson**)

### Kafka Streams Gap Discussion

Big topic. The Analytics team's services both use Kafka Streams heavily and there's no MyKafka equivalent yet.

**James** gave update on "Rapids" (MyKafka stream processing SDK):
- Currently in alpha
- Expected beta: Q4 2024
- Expected GA: Q2 2025
- Will NOT be a drop-in replacement for Kafka Streams (different API, different state management)

**Lisa** (Search): "We had a small Streams usage that we rewrote to basic consumer/producer. It was only about 2 days of work for us. But I think Analytics' usage is way more complex."

Analytics team (not present - sent update via Slack) said their Streams usage includes:
- KTable joins
- Windowed aggregations
- Interactive queries
- Custom state stores

General consensus: Analytics team gets an exception until Rapids is GA. Nobody wants them to do a massive rewrite.

**ACTION ITEM:** @james.thompson to formalize the Streams exception process. Teams with Kafka Streams dependencies can request an exception via JIRA.

### Compatibility Shim vs Full Rewrite Debate

This got heated.

**Tom** (Inventory): "Why can't we just use the compatibility shim in production? If it translates MyKafka API calls to Kafka calls, we don't have to change anything on the Kafka side."

**James** (Platform): "The shim is for local development only. It's not production-grade. It doesn't support all features, the performance characteristics are different, and we can't guarantee its behavior under load."

**Tom**: "But our service is low throughput. Like 100 messages/sec. The shim would be fine."

**Rachel** (Platform): "The point of the migration is to get OFF Kafka infrastructure entirely. Using the shim still requires running Kafka clusters."

**Tom**: "But you just said we have until March. The shim would let us write MyKafka-compatible code now and flip to real MyKafka later."

**James**: "...that's actually not a terrible idea for low-throughput services. Let me think about it."

**Dave** (Payments): "I'd push back on this. The shim doesn't handle positions the same way as real MyKafka. You'll write code that works with the shim and then break when you switch to real MyKafka. We learned this the hard way."

**Sarah** (Order Processing): "Agree with Dave. Just do the full migration. It's not that bad once you understand the differences."

No resolution. James to follow up with a recommendation. (**ACTION ITEM: @james.thompson**)

### Platform Team Announcements

**Rachel** shared updates:

1. **MyKafka 2.4 released** - JSON Schema support added, performance improvements to the Java client, new admin API endpoints
2. **Self-service stream provisioning** coming in October. No more JIRA tickets to create streams! (crowd goes wild)
3. **Service account provisioning** - working on making this self-service too, ETA end of Q4. In the meantime, they've added more people to handle requests. Target SLA: 1 business day.
4. **New Grafana dashboard templates** available. Includes consumer lag, producer throughput, error rates. [Link to templates](https://grafana.internal.company.com/dashboards/mykafka-templates)
5. **Office hours** continuing every Tuesday 2-3pm PT. Drop-in, no appointment.

### Action Items

| Action | Owner | Due |
|--------|-------|-----|
| Publish migration playbook with lessons learned | @james.thompson | Sept 20 |
| Formalize Kafka Streams exception process | @james.thompson | Sept 12 |
| Follow up on compatibility shim for production use | @james.thompson | Sept 19 |
| Update FAQ with new timeline | @rachel.wong | Sept 6 |
| Share Spring Boot migration guide on wiki | @sarah.martinez | Sept 10 |
| File service account requests for Inventory team | @tom.nguyen | Sept 9 |

---

## August 22, 2024

**Attendees:** James T., Rachel W., Kevin O., Dave C., Sarah M., Tom N., Lisa P., Mike R., Priya S.

### Migration Status Update

Payments team close to done (Dave says 1 more week of dual-write monitoring). Search team completed.

Everyone else still planning or just starting.

### Service Account Pain

Multiple teams reported issues with service account setup. Main complaints:
- Takes too long to get accounts provisioned (2-5 business days)
- Permissions model is confusing (`stream:read` vs `stream:consume` - why are these different??)
- Error messages when auth fails are unhelpful
- Legacy auth endpoint vs new IAM endpoint confusion

**Rachel** acknowledged the issues. Platform team is working on:
- Better error messages (PLAT-8901)
- Consolidating the auth endpoints (PLAT-8923) -- no ETA yet
- Documentation improvements

**Kevin** (SRE) asked whether we're seeing auth failures in production for the teams that have migrated. Rachel said the Search team had one incident in week 1 (token refresh race condition, fixed in client library 2.3.1). No other prod auth issues.

### Dave's Migration Retrospective

Dave gave a quick summary of the Payments team's migration experience. Highlights:
- Took ~6 weeks total
- Offset vs position was the biggest gotcha
- Auth setup was painful but manageable
- Performance is comparable or slightly better
- Would recommend starting with the service account request and reading the position semantics docs before writing any code

Dave committed to writing a detailed lessons learned doc. (**ACTION ITEM: @dave.chen** - DONE, see [lessons learned](mykafka-migration-lessons-learned.md))

### Testing Strategy Discussion

**Sarah** asked about the recommended testing strategy for migration. Two schools of thought:

1. **Test against the MyKafka emulator locally** - Platform team's recommendation
2. **Test against Kafka with the compat shim locally, then test against real MyKafka in staging** - What most teams are actually doing

James said both are valid. The emulator is getting better but acknowledged it has bugs. Suggested testing against real MyKafka in staging as the primary validation point, with local tests being for iteration speed.

**Kevin** (SRE) strongly recommended a dual-write period in production: produce to both Kafka and MyKafka, consume from MyKafka, use Kafka as fallback. "This is how we do every infrastructure migration. Don't yolo it."

### Action Items

| Action | Owner | Due |
|--------|-------|-----|
| Write migration lessons learned | @dave.chen | Aug 30 |
| Improve auth error messages | @rachel.wong / Platform | ongoing |
| Share testing strategy recommendation | @james.thompson | Aug 29 |

---

## August 8, 2024

**Attendees:** James T., Rachel W., Kevin O., Dave C., Lisa P., Mike R., Priya S., Andy K.

(Short meeting - several people on PTO)

### Quick Status Check

- Search team: Done! Lisa's team finished last week. Smooth migration overall, took ~3 weeks. Main issues were around topic-to-stream name mapping and coordinating with downstream consumers.
- Payments team: In progress, dual-write phase. Dave says going well so far.
- Everyone else: Still planning / waiting on service accounts.

### The Deadline Question

**Andy** (Shipping): "I'm going to be honest, there's no way we make the Q3 deadline. We have holiday freeze starting Oct 15 and we haven't started."

**Mike** (Notifications): "Same. We can probably start in September but won't finish by end of September."

**Priya** (User Service): "Our service is Tier 2 so we have until Q4, but even that's tight. We have three other commitments for Q4."

James took note. Said he'd bring this up with Jennifer (VP Eng) at their next 1:1.

**Kevin** (SRE) shared that the Kafka cluster costs are $193k/month. "Every month we delay, that's the burn rate. Not trying to pressure anyone, just giving context for the urgency."

### MyKafka 2.4 Preview

Rachel gave a preview of MyKafka 2.4 features (since released):
- JSON Schema support (finally!)
- Client-side compression (gzip, snappy, lz4)
- Improved consumer group rebalance protocol (addresses some of the flakiness)
- New `mykafka-tools` commands for bulk stream operations
- Bug fix for the timestamp-seeking edge case Lisa's team reported

### Misc

- James reminded everyone about the Tuesday office hours. "Please come. We had 2 people show up last week and Rachel prepared a whole demo."
- Kevin asked teams to set up their Grafana dashboards BEFORE migrating, not after. "I don't want to debug your consumer lag issue blind at 2am."
- Someone asked about multi-region support. James said it's on the roadmap for 2025. For now, each region has its own MyKafka cluster and cross-region replication is manual.

### Action Items

| Action | Owner | Due |
|--------|-------|-----|
| Raise timeline concerns with VP Eng | @james.thompson | Aug 12 |
| Set up Grafana dashboards for Notifications | @mike.ross | Aug 15 |
| Publish MyKafka 2.4 changelog | @rachel.wong | Aug 12 |

---

## July 25, 2024

**Attendees:** James T., Rachel W., Kevin O., Dave C., Sarah M., Tom N., Lisa P., Mike R., Priya S., Andy K., Jennifer L. (VP Eng)

### Kickoff: Kafka to MyKafka Migration

**Jennifer** opened the meeting. This is now an official company priority for H2. It's in the OKRs. Every team needs to have a migration plan.

Key points from Jennifer:
- The Kafka infrastructure costs are unsustainable
- MyKafka integrates better with our stack and will be the strategic platform going forward
- She understands this is a lot of work and the Platform team is here to help
- ~~No exceptions to the Q3/Q4 timeline~~ (ed: this was later revised, see Sept 5 notes)
- Teams should budget 2-3 sprints for migration

**James** presented the migration overview:
- Shared the official migration guide docs
- Explained the Tier 1/2/3 classification
- Walked through the high-level steps
- Introduced the `mykafka-spring-boot-starter` for Spring Boot teams
- Announced the Tuesday office hours

### Initial Reactions

Teams were... apprehensive. Main concerns raised:

- **Dave** (Payments): "We're the guinea pigs for this. Wish we had more documentation from teams that have already done it." (Fair point - Search team was the only one at this point and Lisa hadn't written anything up yet.)
- **Tom** (Inventory): "2-3 sprints seems optimistic. Our service has 12 Kafka topics and 8 consumer groups."
- **Andy** (Shipping): "We use Kafka Streams. Is that supported?" James: "...not yet."
- **Sarah** (Order Processing): "What's the rollback plan if MyKafka has issues in production?" James: "Dual-write to both during transition. We'll have a runbook for rollback."
- **Priya** (User Service): "Can we get dedicated support from the Platform team during our migration?" James: "Come to office hours, or if you need more, file a PLAT JIRA and we'll schedule a pairing session."

### Platform Team Resources

Rachel shared what's available:
- Official docs: https://docs.internal.company.com/mykafka/
- Migration guide: https://docs.internal.company.com/mykafka/migration
- Spring Boot starter: `mykafka-spring-boot-starter` (version 2.0.x at the time, now 2.1.x)
- CLI tools: `mykafka-tools` (install via `brew install mykafka-tools` on company homebrew tap)
- Slack channels: #kafka-to-mykafka-migration, #platform-dev-support
- Office hours: Tuesdays 2-3pm PT

### Action Items

| Action | Owner | Due |
|--------|-------|-----|
| Each team: inventory your Kafka usage | All tech leads | Aug 8 |
| Each team: draft migration plan | All tech leads | Aug 15 |
| Platform: publish FAQ wiki page | @james.thompson | Aug 1 |
| Platform: prepare migration estimation template | @rachel.wong | Aug 5 |
| SRE: set up MyKafka monitoring dashboards | @kevin.okafor | Aug 8 |

---

*Notes compiled by rotating note-taker. This quarter: @sarah.martinez, @mike.ross, @tom.nguyen, @priya.sharma (rotating each meeting).*

*Errors? Missing context? Edit directly or ping the note-taker for that week.*
