# Day 22: Lakebase, Databricks Apps and Checkpoint 3

**Time:** 3 hours. Lesson 60 min, mock 60 min, scoring 15 min, capstone milestone 3 45 min. Drills (SQL 43–44, Python 43–44) can move to a commute

## Outcomes

You can explain when an operational database belongs next to the lakehouse, design an internal data application, and show that you can discuss governance, BI and AI under pressure.

## Why it matters

Until recently, the answer to "how does the app read the gold table?" was "export it to another database". Now the platform includes managed Postgres and application hosting. Interviewers use this topic to see whether you know the difference between analytical and transactional work.

## Lesson

### OLTP and OLAP

| | Transactional (OLTP) | Analytical (OLAP) |
|---|---|---|
| Typical query | One order by key | Revenue by city for a year |
| Rows touched | A few | Millions |
| Writes | Many small, concurrent | Large batches |
| Storage | Row-oriented, B-tree indexes | Column-oriented files |
| Latency target | Milliseconds | Seconds |
| On Databricks | Lakebase | Delta tables with a SQL warehouse |

A Delta table is a poor place for a shopping cart, because every small update creates files and a commit. A Postgres table is a poor place for a two-year trend. Each engine is good at one of them.

### Lakebase

**Lakebase** is a managed, serverless Postgres database that is integrated with Unity Catalog. Storage is separate from compute, which makes these features possible:

- **Autoscaling and scale to zero** for compute.
- **Branches:** an instant copy-on-write copy of the database, including data. Give every pull request its own database.
- **Instant restore** to a point in time.
- **Read replicas and high availability.** After a failover, the connection string stays the same.

**Moving data between the two worlds:**

```text
 Delta gold table --- synced table ---> Lakebase (read-only copy)     "reverse ETL"
 Lakebase table ---- change data feed -> Delta history table           Public Preview
```

| Sync mode | Behaviour | Choose when |
|---|---|---|
| Snapshot | Full copy each time | More than about 10% of rows change per cycle |
| Triggered | Applies changes on demand or on a schedule | Known cadence; needs change data feed |
| Continuous | Seconds of lag; minimum interval 15 seconds | Freshness is worth the cost |

A synced table is owned by its pipeline. Applications keep their own writable tables beside it, and join them in Postgres. Do not edit synced rows.

**Connection details that surprise teams:** OAuth tokens expire after one hour, so the application must refresh them when it opens new connections. Idle connections are closed after 24 hours. Use a connection pool and retries.

### Databricks Apps

**Databricks Apps** hosts web applications (Python frameworks such as Streamlit, Dash and FastAPI, or Node.js) on serverless compute, next to the data, with company sign-in included.

Two identities exist, and the choice is a security decision:

| | App authorisation | User authorisation |
|---|---|---|
| Runs as | The app's own service principal | The signed-in user |
| Row filters | Same data for everybody | Applied per user |
| Use for | Background work, shared data | Anything with per-user access |

If an app queries with its service principal, then every user of the app has the app's access. This is the most common security mistake in internal tools.

### Choosing the serving layer

| Need | Layer |
|---|---|
| Dashboard and ad hoc SQL | SQL warehouse |
| Sub-second analytical queries at high concurrency | Lakehouse//RT (Public Preview) |
| Key lookups in milliseconds, application state, writes | Lakebase |
| Model predictions | Model Serving |
| Internal tool | Databricks Apps with Lakebase and a warehouse |
| Public application with heavy traffic | Your normal application platform, calling Lakebase or an API |

### Example: a stock correction tool

Store managers must correct stock counts, and see yesterday's forecast.

```text
 gold.demand_forecast --synced table--> Lakebase: gold.demand_forecast (read)
                                        Lakebase: app.stock_corrections (write)  <-- Databricks App (user identity)
 silver.stock_corrections <--change data feed / pipeline-- app.stock_corrections
```

*SQL · Not executed here*

```sql
-- In Lakebase (Postgres)
CREATE TABLE app.stock_corrections (
  correction_id  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  store_id       INT NOT NULL,
  product_id     INT NOT NULL,
  counted_qty    INT NOT NULL CHECK (counted_qty >= 0),
  reason         TEXT NOT NULL,
  corrected_by   TEXT NOT NULL,
  corrected_at   TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX ON app.stock_corrections (store_id, corrected_at DESC);
```

The table is append-only: a correction of a correction is another row. That gives an audit trail, and makes the feed to silver simple.

## Common mistakes

| Symptom | Cause | Fix |
|---|---|---|
| App fails every hour | OAuth token not refreshed | Generate tokens for new connections |
| Users see other stores' data | App authorisation used | User authorisation with row filters |
| Synced values revert | Someone edited the Postgres copy | Change the source table |
| Slow first request | Scale to zero | Minimum compute for production |

## Mock interview 3: governance, serving and AI (60 minutes)

### Section A: rapid questions (12 minutes)

| # | Question | Points a full answer must contain |
|---|---|---|
| 1 | Which grants does a reader need? | `USE CATALOG`, `USE SCHEMA`, `SELECT` |
| 2 | Row filter or `GRANT`? | Grant opens; filter restricts |
| 3 | Why ABAC? | One policy, many tables, owner cannot remove |
| 4 | What is an NCC? | Account-level object for serverless private endpoints |
| 5 | Timeout or 403? | Network, or refused by the service |
| 6 | Purge or vacuum first? | Purge, then vacuum after retention |
| 7 | Scale up or out for queueing? | Out |
| 8 | What is a metric view? | Measures defined once, grouped at query time |
| 9 | What is leakage? | Information from after the prediction time |
| 10 | Recall@k? | Share of questions whose right chunk is in the first k |

### Section B: SQL (15 minutes)

*"Return, for each customer with at least two delivered orders, the median days between consecutive orders, and flag those whose time since the last order is more than twice that median. Take 2026-12-10 as today."*

*SQL · Tested on local Spark*

```sql
WITH d AS (
  SELECT customer_id, to_date(order_ts) AS day,
         datediff(to_date(order_ts), LAG(to_date(order_ts)) OVER (PARTITION BY customer_id ORDER BY order_ts)) AS gap
  FROM orders WHERE status = 'DELIVERED'),
a AS (
  SELECT customer_id, COUNT(*) AS orders, percentile(gap, 0.5) AS median_gap, MAX(day) AS last_day
  FROM d GROUP BY customer_id HAVING COUNT(*) >= 2)
SELECT customer_id, orders, median_gap, datediff(DATE'2026-12-10', last_day) AS days_since,
       datediff(DATE'2026-12-10', last_day) > 2 * median_gap AS at_risk
FROM a ORDER BY at_risk DESC, customer_id;
```

**Output (from an actual run)**

| customer_id | orders | median_gap | days_since | at_risk |
|---|---|---|---|---|
| 1 | 6 | 14 | 39 | True |
| 7 | 2 | 23 | 53 | True |
| 2 | 3 | 30.5 | 38 | False |
| 3 | 3 | 29.5 | 37 | False |
| 4 | 3 | 31.5 | 31 | False |
| 6 | 3 | 26 | 34 | False |
| 8 | 2 | 25 | 43 | False |
| 9 | 2 | 25 | 35 | False |

Points to mention: `percentile` ignores the NULL first gap; with a median of 0 (two orders on one day), everybody is "at risk", so set a minimum of one day in real use; with so few orders the measure is noisy, so ask for a minimum count.

### Section C: design (20 minutes)

*"Marketing wants an assistant that answers 'which customers should we contact this week, and why?' Design it, with governance."*

Points to reach:

1. **Clarify:** who uses it, which decision follows, may it show names and phone numbers, what is the measure of success?
2. **Do not start with an LLM.** The list is a batch churn model joined with rules. The assistant explains and explores it.
3. **Data:** `gold.customer_360` with features at a point in time, `gold.churn_scores` with reasons and model version, and a metric view for figures.
4. **Interface:** Genie Agent on 3 or 4 curated tables, with verified questions.
5. **Governance:** user identity, city row filter, masked contact data, and consent status as a hard filter in the pipeline. A customer without marketing consent must never appear, regardless of the prompt.
6. **Evaluation:** 50 questions with correct answers, and a holdout group to measure whether contacting customers changes behaviour.
7. **Cost and operations:** budget, logging, weekly review of failed questions.

### Section D: incident (13 minutes)

*"At 10:05 an analyst reports that she can see full phone numbers in `gold.support_dashboard`. Go."*

A strong walkthrough: confirm and limit first, by revoking access to the table or disabling the dashboard. Do not begin with root cause while data is exposed. Then scope: who queried it, using `system.access.audit`, since when, and which table versions. Find the cause: probably a new table was created from `silver.customers` by a job identity in the exempt group, and the new column had no tag, so the ABAC mask did not match. Fix: tag the column, verify the mask as a test user, restore access. Inform the privacy or security team at once, because legal deadlines may apply. Prevent: a CI check for untagged PII columns, classification scans, and a test principal that asserts masked output.

## Score yourself

Use the table from Day 7. The target is **19 out of 25**. If governance is your weakest area, repeat Section D aloud tomorrow.

## Capstone milestone 3 (45 minutes, continue on the weekend)

Add governance and serving (Part 2, milestone 3): tags and one ABAC policy or table mask, a metric view with a dashboard, an alert on freshness, and one GenAI feature with an evaluation set of at least 20 examples.

**Done when:** a test user sees masked emails; the dashboard and the metric view return the same revenue as `gold.daily_store_revenue`; and you have an accuracy figure for the GenAI feature.

## Recap

- Lakebase for keys and writes; Delta for scans.
- Synced tables move gold to applications; the change feed brings operations back.
- An app's identity decides what its users can see.
- In a privacy incident: contain, scope, fix, report, prevent.

**Sources:** [Lakebase](https://learn.microsoft.com/en-us/azure/databricks/oltp/projects/), [Synced tables](https://learn.microsoft.com/en-us/azure/databricks/oltp/projects/sync-tables), [Branches](https://learn.microsoft.com/en-us/azure/databricks/oltp/projects/branches), [Lakebase authentication](https://learn.microsoft.com/en-us/azure/databricks/oltp/projects/authentication), [Lakebase change data feed](https://learn.microsoft.com/en-us/azure/databricks/oltp/projects/lakebase-cdf), [Databricks Apps](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/databricks-apps/), [App authorization](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/databricks-apps/auth)
