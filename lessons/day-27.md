# Day 27: System design, four worked cases

**Time:** 6 hours. Four cases at 60 min each (20 min alone, then compare), lab 60 min, drills 45 min (SQL 53–54, Python 53–54), speaking practice 15 min

## Outcomes

You can design a low-latency stream, a multi-tenant platform, a governance-heavy platform and an AI platform, and you can explain what is *different* about each.

## Why it matters

Interviewers choose a case in which one requirement dominates. If you recognise the dominant requirement in the first five minutes, the design follows from it. Today is practice in recognition.

## Lesson

**How to use this day.** Read only the task. Set a timer for 20 minutes. Draw and speak aloud. Then read the solution, and mark what you missed. Reading without trying first gives you almost nothing.

| Case | Dominant requirement | What a weak design misses |
|---|---|---|
| 1. Rider dispatch | Latency | State size, late data, the serving store |
| 2. SaaS analytics | Isolation between customers | Noisy neighbours, cost per customer |
| 3. Hospital group | Privacy and proof | Purpose limitation, erasure, re-identification |
| 4. Company-wide AI assistant | Trust | Permissions in retrieval, evaluation, cost |

## Learn by example

### Case 1: live rider dispatch (streaming)

*"50,000 riders send their position every 3 seconds. Show free riders near a store within 5 seconds, and predict delivery time."*

**Requirements to extract.** Dispatch software reads by store with under 100 ms latency. Positions older than 30 seconds are useless. History is needed for the delivery-time model and for disputes, for 90 days. Losing one position is acceptable, since the next arrives 3 seconds later.

**Sizing.** 50,000 / 3 = 17,000 events/s, 150 bytes each: 2.5 MB/s, 1.44 billion rows and 216 GB raw a day. Event Hubs capacity is planned per throughput unit; check the current limits of the chosen tier. State is only 50,000 keys × about 200 bytes = 10 MB. **The stream is fast, but its state is tiny.** That is the insight.

```text
 Rider app --> Event Hubs --+--> stream A (real-time mode): latest position per rider --> Lakebase / online store
   (key = rider_id)         |        drop events older than 30 s                              |  key lookup by zone
                            |                                                                 v
                            |                                                       Dispatch service <-- ETA endpoint
                            +--> stream B (micro-batch, 1 min): bronze.rider_positions --> silver (90 days)
                                                                                      --> training features
```

**Deep dive 1: two paths, two purposes.** Path A optimises latency, and may lose data. Path B optimises completeness and cost, and may be minutes late. If one path had to do both, it would do neither well.

**Deep dive 2: latest value per rider.** Events arrive out of order. Use `transformWithState` with the key `rider_id`: keep the newest `event_ts`, ignore older ones, and set a timer that marks a rider as offline after 30 seconds. The sink is an upsert by key, so a replay does no harm.

**Finding "near a store".** Convert latitude and longitude to a grid cell (H3) in the stream. The dispatch service asks for riders in the store's cell and the neighbouring cells. This becomes an equality lookup on an index instead of a distance calculation over 50,000 rows.

**Failure.** *Stream A stops:* positions become old, so the dispatch service checks the age of each value, and falls back to assigning by zone. *Hot partition:* keyed by `rider_id`, so load is even. Keying by city would overload Bengaluru. *Replay after an outage:* skip to the newest offsets on path A, because old positions have no value. Path B reads everything.

**Cost.** Path A is always on, with small compute. Path B could even be triggered every 10 minutes.

**Follow-ups.** *"Why not write to Delta and query it?"* Commit frequency and small files, and a lookup in tens of milliseconds is not what Delta is made for. *"Exactly once?"* Not needed on path A, since the newest value wins.

### Case 2: analytics for 2,000 business customers (multi-tenant)

*"Our SaaS product serves 2,000 companies. Give each one dashboards and data export. Some are 1,000 times larger than others."*

**Requirements to extract.** Strict isolation. The largest 20 customers generate 60% of the data and pay for guarantees. Some demand their own encryption key or region. Product management wants the cost per customer.

| Model | Isolation | Cost | Operation | Use for |
|---|---|---|---|---|
| Shared tables with `tenant_id` | Logical, by row filter | Lowest | One pipeline | 1,980 small customers |
| Schema per tenant | Stronger | Medium | 2,000 × objects | Rarely the best |
| Catalog or workspace per tenant | Strongest | Highest | Automation required | Top 20, regulated customers |

**Design.** A hybrid with the **same code** for both:

```text
 Product events --> shared pipeline (tenant_id everywhere) --> shared silver/gold, CLUSTER BY (tenant_id, event_date)
                         | config: tenant -> tier
                         +--> dedicated catalog for tier 1 (own storage, own key)
 Serving: embedded dashboards / API --> identity carries tenant_id --> row filter --> warehouse per tier
 Export:  OpenSharing recipient per tenant, view with current_recipient('tenant_id')
```

**Deep dive 1: isolation that you can prove.** The tenant comes from the authenticated identity or token, never from a request parameter. The filter is an ABAC policy at catalog level on every table tagged `tenant_scoped`, so a new table cannot be forgotten. An automated test logs in as tenant A and tries to read tenant B in every table, on each deployment.

**Deep dive 2: noisy neighbours.** Separate warehouses for tier 1 and the rest, query timeouts and limits per tenant in the API. Clustering by `tenant_id` first makes sure that a small tenant reads only its own few files.

**Cost per tenant.** Storage by share of rows, ingestion by share of events, queries by tenant tag. Good enough to recognise a customer who costs more than they pay.

**Failure.** *One tenant sends malformed data:* quarantine by tenant, others continue. *Backfill for one tenant:* must not block the shared pipeline, so use a separate job with the same code. *Tenant leaves:* contractual deletion. In shared tables, delete by `tenant_id` and purge. In a dedicated catalog, drop it.

**Follow-ups.** *"Why not 2,000 schemas?"* 2,000 × 30 tables = 60,000 objects and a schema change that takes hours. *"A customer wants to run SQL."* A dedicated warehouse with limits, or a share to their own platform.

### Case 3: research platform for a hospital group (governance)

*"12 hospitals. Doctors, researchers and administrators need data. Regulators may inspect at any time."*

**Requirements to extract.** Treatment, research and billing are different **purposes** with different rights. Patients can withdraw research consent. The researcher must not be able to identify patients. All access must be provable for years.

```text
 Hospital systems --> [prod_clinical]  identified data, isolated catalog, workspace A (clinicians, small team)
                          |
                          |  controlled pipeline: consent check, keyed pseudonyms, generalise dates and pincodes,
                          |                       remove free text, minimum group size
                          v
                     [prod_research]   pseudonymised data, workspace B (researchers), no path back
                          |
                          v
                     project schemas with expiry date --> approved exports only
 Key for pseudonyms: Key Vault, only the pipeline identity may read it
```

**Deep dive 1: separation by purpose.** Two catalogs, bound to different workspaces, with different administrators. Masking alone would leave a single mistake between a researcher and identified data. With separate storage, it takes several.

**Deep dive 2: re-identification.** Removing names is not enough. Birth date, pincode and rare diagnosis together can identify a person. Generalise until each combination of these attributes has at least, for example, 10 patients (k-anonymity). A tested example of the check:

*SQL · Tested on local Spark*

```sql
WITH patients AS (SELECT * FROM VALUES
  ('560001', 1980, 'A'), ('560001', 1981, 'A'), ('560002', 1983, 'A'), ('560003', 1984, 'B'),
  ('560003', 1986, 'A'), ('570001', 1951, 'B') AS p(pincode, birth_year, diagnosis_group)),
exact AS (SELECT MIN(n) AS k FROM (SELECT COUNT(*) AS n FROM patients GROUP BY pincode, birth_year)),
general AS (SELECT concat(left(pincode, 3), 'xxx') AS area, floor(birth_year / 10) * 10 AS decade, COUNT(*) AS n FROM patients GROUP BY ALL)
SELECT (SELECT k FROM exact) AS smallest_group_exact, area, decade, n,
       CASE WHEN n >= 3 THEN 'publish' ELSE 'suppress' END AS decision
FROM general ORDER BY area, decade;
```

**Output (from an actual run)**

| smallest_group_exact | area | decade | n | decision |
|---|---|---|---|---|
| 1 | 560xxx | 1980 | 5 | publish |
| 1 | 570xxx | 1950 | 1 | suppress |

**Deep dive 3: withdrawal of consent.** A consent table is joined at every refresh, so the patient disappears from the next version. The erasure process of Day 16 removes them physically. Published results stay valid, which must be explained in the consent form. That is a legal question, not an engineering one.

**Proof.** Audit logs are copied to an immutable store for the legally required period, because system tables keep 395 days. A quarterly access review with the owners, as a generated report. Policies in Git show who approved which rule and when.

**Failure.** *New column with patient names appears in a source:* the default is "deny". Unclassified columns do not leave the clinical catalog. *A pseudonym key leaks:* rotate it and regenerate the research catalog, which is possible because it is derived data.

**Follow-ups.** *"Two hospitals and a pharma company want to combine data."* A clean room with approved notebooks and minimum group sizes. *"Emergency access?"* A time-limited role with automatic expiry, a reason, and an alert.

### Case 4: assistant for 20,000 employees (AI platform)

*"Employees should ask questions about policies, tickets and business figures in one place."*

**Requirements to extract.** Three different types of question need three techniques. Permissions must be exactly those of the source systems. Wrong answers about HR or law are expensive. There is a monthly budget.

```text
                           +--> documents:  AI Search (hybrid + group filter) --> cited passages
 User --> App --> Agent ---+--> figures:    Genie Agent on metric views      --> SQL + result
 (user identity)   |       +--> actions:    narrow tools (create ticket)     --> confirmation first
                   v
         Unity Gateway: allowed models, budgets, rate limits, guardrails, logs
                   v
         MLflow traces --> sampled evaluation --> weekly review of failures --> test set
 Indexing: SharePoint, ticket system --> bronze (raw + permissions) --> parsed, chunked, deduplicated --> index
```

**Deep dive 1: permissions.** The connector reads documents *and* their access lists. Each chunk stores the allowed groups. Every search filters by the current groups of the user. When permissions change at the source, the change must reach the index within a defined time, for example one hour. Measure this lag like any other SLO.

**Deep dive 2: quality.** One test set per domain, owned by that domain: HR writes 50 questions with expected facts. A domain goes live when it reaches its target. The answer shows its sources, its date, and a feedback button. "I don't know" is measured, not punished.

**Cost.** 20,000 employees × 5 questions a day × 4,000 tokens = 400 million tokens a day. The main levers are a small model for routing and simple questions, short contexts through reranking, and a cache for repeated policy questions.

**Failure.** *Model provider down:* fallback in the gateway. *Old policy quoted:* validity dates as a filter, and deletion of outdated documents. *Prompt injection through a ticket:* tools with minimal rights, no external sending, confirmation of actions.

**Rollout.** One domain, 200 users, six weeks. Then decide with data. A launch for all 20,000 on one day would combine all risks.

**Follow-ups.** *"Why not one large index?"* You could, with filters. Separate indexes for very sensitive domains limit the damage of one mistake. *"How do you prove value?"* Time saved in a sample, fewer HR tickets, repeated use after four weeks.

## Lab

1. Do all four cases against the timer. Score yourself with the table from Day 7.
2. Choose the weakest one. Do it again tomorrow without looking.
3. Take KiranaKart's capstone and present it as a design interview: requirements first, although you know the answer.
4. **Check:** in each case, did you say the dominant requirement aloud in the first five minutes?

## Decision table

| Signal in the task | Think of |
|---|---|
| "within seconds" | Real-time mode, small state, key-value serving |
| "per customer", "embedded" | Tenant key, row filter, tiers, cost per tenant |
| "patients", "regulator", "bank" | Purpose, separate catalogs, proof, retention |
| "ask questions", "assistant" | Retrieval permissions, evaluation, gateway |
| "from 80 systems" | Metadata-driven ingestion, conforming keys |
| "after an acquisition" | Federation first, then migration in waves |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| One pipeline for all latencies | Wish for simplicity | Separate paths by purpose |
| Tenant filter in the dashboard | Security in the presentation layer | Policy on the data |
| "We mask the names" | Direct identifiers only | Combinations, minimum group size |
| Demo with all documents | Permissions forgotten | Filter by user groups on the server |

## Check yourself

**1. (Recall) Why is the dispatch state small?** One value per rider, not the history.

**2. (Recall) Which tenant model suits 1,980 small customers?** Shared tables with a tenant key and row filters.

**3. (Recall) What is k-anonymity?** Each combination of identifying attributes occurs for at least k people.

**4. (Applied) After an outage, should path A process old positions?** No. Begin with the newest offsets.

**5. (Applied) Which clustering for the shared tenant tables?** `tenant_id`, then date.

**6. (Applied) What does a researcher get instead of the patient ID?** A keyed pseudonym, whose key only the pipeline can read.

**7. (Scenario) The largest tenant's query slows down everybody.** Move them to their own warehouse, set timeouts, and check that clustering works for their queries.

**8. (Scenario) The assistant gives correct answers, but employees do not use it.** Measure where they ask instead, integrate it there, and choose questions that matter. Adoption is a product problem.

## Interview questions

**1. How do you guarantee tenant isolation?**
*Strong answer:* "Identity-based filter enforced on the data by catalog-level policy, tenant key in every table, dedicated storage for the highest tier, and an automated cross-tenant test in each release. I assume that one layer fails, so there are at least two."
*Follow-up:* "How do you debug a customer's problem?" Time-limited support access that is logged and visible to the customer.
*Weak answer:* "`WHERE tenant_id = ?` in the backend."

**2. When do you use two pipelines for the same data?**
*Strong answer:* "When consumers have contradictory needs, such as five-second latency and complete history. Both read the same source, share the transformation code where possible, and have a clear owner. I also define which one is the truth: the complete one."
*Follow-up:* "Isn't this the Lambda architecture?" Similar in shape, but without two code bases for the same result. The fast path serves a different question.
*Weak answer:* "Never, one pipeline is cleaner."

**3. How do you design for a regulator's inspection?**
*Strong answer:* "Show who could access, who did, who approved it and why. So: policies as code, grants through groups with owners, an immutable audit copy, access reviews, and lineage. If evidence has to be collected by hand, then the design has failed."
*Follow-up:* "How long do you keep audit logs?" As long as law and policy require. System tables alone are not enough beyond about 13 months.
*Weak answer:* "We have audit logs."

**4. How do you limit the cost of an AI assistant?**
*Strong answer:* "Model routing, shorter context, caching, budgets per user and team in the gateway, and removing low-value use. I track cost per *solved* question, not per call."
*Follow-up:* "One team uses 80% of the budget." Look at the value first. If it is useful, fund it separately.
*Weak answer:* "Use a cheaper model."

**5. Defend your weakest decision in the last design.**
*Strong answer:* Names a real weakness, for example "Lakebase is an additional system to operate. I accept it because of the latency. If 500 ms were enough, I would remove it."
*Follow-up:* "What would make you change your mind?" A measurable condition.
*Weak answer:* "I think the design is good."

## Recap

- Find the dominant requirement in five minutes.
- Fast path and complete path answer different questions.
- Enforce isolation on data, and test it automatically.
- Pseudonymise by pipeline into a separate place.
- AI platforms stand or fall with permissions and evaluation.

**Sources:** [Real-time mode](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/real-time), [Stateful applications](https://learn.microsoft.com/en-us/azure/databricks/stateful-applications/), [ABAC](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/), [OpenSharing](https://learn.microsoft.com/en-us/azure/databricks/opensharing/), [Unity Gateway](https://learn.microsoft.com/en-us/azure/databricks/ai-gateway/). The designs are the author's; volumes are invented for practice.
