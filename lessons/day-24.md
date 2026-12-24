# Day 24: Observability and FinOps

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 47–48, Python 47–48), 15 min speaking practice

## Outcomes

You can answer "is the platform healthy, is the data on time, what does it cost, and who spends it?" from system tables. You can also run a cost reduction with evidence.

## Why it matters

"Tell me about a time you reduced cost" is asked in nearly every senior interview. Most answers contain a number that the candidate cannot explain. After today, you can show the method: measure, attribute, change, verify.

## Lesson

### Three questions, three kinds of signals

| Question | Signals | Source |
|---|---|---|
| Is the platform healthy? | Failed jobs, duration, queueing, memory | System tables, Spark UI, Azure Monitor |
| Is the data good? | Freshness, volume, expectations, drift | Event logs, data quality monitoring, own checks |
| Is it worth the money? | DBUs, VM cost, cost per product | Billing tables, Azure Cost Management |

A job can be green while the data is wrong. **Alert on data products, not only on jobs.** "gold.daily_revenue has no row for yesterday at 07:00" covers every possible reason, including a job that never started.

### System tables

| Table | Use |
|---|---|
| `system.billing.usage`, `system.billing.list_prices` | Consumption and list price |
| `system.lakeflow.jobs`, `job_run_timeline`, `job_task_run_timeline` | Jobs and runs |
| `system.lakeflow.pipelines`, `pipeline_events` | Pipelines, quality metrics |
| `system.query.history` | Queries on warehouses and serverless compute |
| `system.compute.clusters`, `node_timeline`, `warehouse_events` | Configuration, utilisation, scaling |
| `system.access.audit`, `table_lineage`, `column_lineage` | Who did what, and dependencies |
| `system.storage.table_metrics_history`, `predictive_optimization_operations_history` | Table size and maintenance |

Know the limits: they are not real time (billing records typically arrive within about 12 hours, and pipeline events within about 5 minutes); most are kept for 395 days free of charge; some are regional and some are global; and `jobs` holds one row per *change*, so take the latest version.

### How cost works

```text
Classic:     DBUs x DBU price   +   Azure VMs, disks, network (separate on the Azure bill)
Serverless:  DBUs x DBU price       (compute infrastructure included)
Both:        +  storage, transactions, networking
```

A comparison that only looks at DBUs makes classic compute look cheap. Always add the VM cost.

**The billing query, done correctly.** Prices change over time, so join on the validity period, not only on the SKU:

*SQL · Tested on local Spark*

```sql
WITH usage AS (SELECT * FROM VALUES
    ('JOBS', DATE'2026-11-10', 100.0, 'job-1'), ('JOBS', DATE'2026-11-20', 100.0, 'job-1'),
    ('JOBS', DATE'2026-11-20',  40.0, 'job-2') AS t(sku, usage_date, dbu, job_id)),
prices AS (SELECT * FROM VALUES
    ('JOBS', DATE'2026-01-01', DATE'2026-11-15', 0.30), ('JOBS', DATE'2026-11-15', NULL, 0.35) AS p(sku, start_date, end_date, price)),
wrong AS (SELECT job_id, SUM(dbu * price) AS cost FROM usage JOIN prices USING (sku) GROUP BY job_id),
correct AS (SELECT job_id, SUM(dbu * price) AS cost FROM usage u JOIN prices p
          ON u.sku = p.sku AND u.usage_date >= p.start_date AND (u.usage_date < p.end_date OR p.end_date IS NULL) GROUP BY job_id)
SELECT job_id, w.cost AS without_period, c.cost AS with_period FROM wrong w JOIN correct c USING (job_id) ORDER BY job_id;
```

**Output (from an actual run)**

| job_id | without_period | with_period |
|---|---|---|
| job-1 | 130.000 | 65.000 |
| job-2 | 26.000 | 14.000 |

(The prices are invented.) Without the period, each usage row matches two prices, and the cost doubles. The real query:

*SQL · Not executed here*

```sql
WITH job_cost AS (
  SELECT u.workspace_id, u.usage_metadata.job_id,
         COUNT(DISTINCT u.usage_metadata.job_run_id) AS runs,
         SUM(u.usage_quantity * p.pricing.default)   AS list_cost
  FROM system.billing.usage u
  JOIN system.billing.list_prices p
    ON u.cloud = p.cloud AND u.sku_name = p.sku_name
   AND u.usage_start_time >= p.price_start_time
   AND (u.usage_end_time <= p.price_end_time OR p.price_end_time IS NULL)
  WHERE u.billing_origin_product = 'JOBS' AND u.usage_date >= current_date() - 30
  GROUP BY ALL),
latest_job AS (
  SELECT * FROM system.lakeflow.jobs
  QUALIFY ROW_NUMBER() OVER (PARTITION BY workspace_id, job_id ORDER BY change_time DESC) = 1)
SELECT j.name, c.runs, ROUND(c.list_cost, 2) AS list_cost, ROUND(c.list_cost / c.runs, 2) AS cost_per_run
FROM job_cost c LEFT JOIN latest_job j USING (workspace_id, job_id)
ORDER BY list_cost DESC LIMIT 20;
```

This is **list** price. Your contract may have discounts, and the VM cost of classic compute is not included.

### Attribution

Cost that belongs to nobody is not reduced by anybody.

- **Tags:** require `team`, `env` and `product` through compute policies. For serverless, attach **serverless usage policies** (Public Preview), which carry tags.
- **Tags apply only from now on.** Start early.
- **Shared warehouses:** split by query. `system.billing.attributed_cost` (Beta) estimates the cost of each query. It leaves out idle time, so the parts add up to less than the total. Show idle cost as its own line.
- Then report **cost per data product** and **cost per business unit**, for example ₹ per 1,000 orders. A rising total is fine if orders grow faster.

**Budgets** in the account console monitor spending in total or by tag, and send alerts. They do not stop workloads, with the exception of Unity Gateway budgets, which can block usage. Alerts come after the spending, because billing data has a delay.

### Where the money usually is

In the order in which I would look:

1. **Idle compute:** warehouses with a 60-minute auto-stop, all-purpose clusters over the weekend, serving and vector search endpoints from demos.
2. **Wrong type:** scheduled jobs on all-purpose clusters, which have a higher DBU rate than job compute.
3. **Too often:** a pipeline every 5 minutes for a report that is read once a day. Continuous where triggered is enough.
4. **Too much:** full recomputation instead of incremental, missing file pruning, `SELECT *`.
5. **Badly sized:** clusters with 15% CPU use, or the opposite: small clusters that spill for hours.
6. **Nobody uses it:** tables and dashboards without readers for 90 days. Lineage and query history show them. This is the best saving, because it also removes maintenance.
7. **Price:** commitments and spot VMs, last. First reduce waste, then commit to the rest.

### Service levels

| Term | Meaning | Example |
|---|---|---|
| SLI | What you measure | Minutes between the event and its row in silver |
| SLO | Your target | 95% under 15 minutes each week |
| SLA | A promise with consequences | Revenue report at 07:00 on 99% of working days |

Define at most three per data product: **freshness, completeness, correctness**. An SLO of 100% is not serious, because it forbids change. The gap to 100% is the **error budget**: if you have used it, work on reliability before new features.

### Alerts that people do not ignore

- Every alert needs an **owner, an action and a link to a runbook**.
- Two levels: *page* (customers are affected now) and *ticket* (look today).
- Alert on symptoms ("report late"), and use causes ("task slow") for diagnosis.
- Review weekly, and delete alerts that nobody acted on.

**Azure Monitor.** Enable **diagnostic settings** on the workspace to send logs to Log Analytics, a storage account or Event Hubs. Then security teams can use KQL and existing action groups. Databricks recommends the `system.access.audit` table for audit analysis, and warns about copying sensitive logs outside. Use Azure Monitor where the company's operations centre needs it. The DP-750 exam covers this path.

```text
DatabricksJobs
| where TimeGenerated > ago(1d) and ActionName == "runFailed"
| summarize failures = count() by tostring(parse_json(RequestParams).jobId)
| order by failures desc
```

UNVERIFIED: the exact action name depends on the log schema version. List the real values first with `DatabricksJobs | distinct ActionName`.

### Monitoring by CLI, SDK and REST API

System tables are the best source for history, but they arrive with a delay. For the state *now*, for your own tools and for automation, ask the API. All three ways use the same API and the same rights.

*Command line · Not executed here*

```bash
databricks jobs list-runs --active-only --output json                # what is running
databricks jobs get-run <run-id> --output json                       # state and tasks of one run
databricks jobs repair-run <run-id> --rerun-all-failed-tasks         # repair
databricks pipelines list-pipeline-events <pipeline-id> --output json
databricks api get "/api/2.2/jobs/runs/list?completed_only=true&limit=5"   # any REST path
```

With the Python SDK, the authentication comes from the environment (a notebook, a CLI profile or OIDC in CI), so there is no token in the code:

*Python · Not executed here*

```python
from collections import Counter
from datetime import datetime, timedelta, timezone
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
since = int((datetime.now(timezone.utc) - timedelta(hours=24)).timestamp() * 1000)     # milliseconds
runs = list(w.jobs.list_runs(completed_only=True, start_time_from=since))              # the SDK handles the pages
print(Counter(r.state.result_state.value for r in runs if r.state.result_state))

for r in runs:
    if r.state.result_state and r.state.result_state.value == "FAILED":
        print(r.run_name, r.run_page_url, r.state.state_message)
```

| Need | Best way |
|---|---|
| Trends, cost, all workspaces of a region | System tables |
| Notification when a job fails | Notification in the job definition |
| State now, start or repair from another system | SDK or REST |
| A person at the command line | CLI |
| VM metrics and platform logs beside other Azure services | Azure Monitor, Log Analytics |

Two mistakes: a loop that asks for the state every second runs into rate limits, so ask with growing pauses, or let the job send a webhook. And do not build a second monitoring system with the API if a system table and an alert are enough.

### Data quality monitoring

For table-level anomalies, **anomaly detection** learns the usual freshness and completeness of tables in a schema without rules. It is a good safety net below your explicit checks. Results are stored in `system.data_quality_monitoring.table_results`.

A simple version of the idea, to understand it:

*Python · Tested*

```python
import statistics as st

def is_anomaly(history, today, z=3.0, min_history=7):
    """Robust z-score: the median and MAD are not disturbed by one bad day in the history."""
    if len(history) < min_history:
        return None                                   # too little data to judge
    med = st.median(history)
    mad = st.median(abs(x - med) for x in history) or 1
    return abs(today - med) / (1.4826 * mad) > z

rows = [10_200, 9_900, 10_100, 10_350, 9_800, 50, 10_050, 10_150]   # day 6 was an incident
print("today 9,700 :", is_anomaly(rows, 9_700))
print("today 6,000 :", is_anomaly(rows, 6_000))
mean, sd = st.mean(rows), st.stdev(rows)
print("ordinary z-score for 6,000: %.2f -> missed" % (abs(6_000 - mean) / sd))
```

**Output (from an actual run)**

```text
today 9,700 : False
today 6,000 : True
ordinary z-score for 6,000: 0.80 -> missed
```

The incident in the history inflates the normal standard deviation, so the ordinary method misses the next problem. Weekly seasonality needs one more step: compare Mondays with Mondays.

## Learn by example

**Problem.** KiranaKart's monthly platform bill rose from ₹18 lakh to ₹31 lakh in three months. The CFO wants an explanation on Friday.

**Naive solution.** Reduce all clusters by 30%.

**What goes wrong.** Two important jobs now miss their deadline, retries add cost, and the real cause remains.

**Improved solution.**

*Step 1, decompose.* Growth by product, team and SKU, comparing two months:

| Driver | Change | Finding |
|---|---|---|
| New vector search and serving endpoints | +₹5.2 lakh | Two of three are unused demos |
| BI warehouse | +₹3.9 lakh | A dashboard refreshes every minute, 24 hours a day |
| Orders pipeline | +₹2.4 lakh | Full refresh each night, since a `rand()` was added |
| Everything else | +₹1.5 lakh | Matches growth in orders |

*Step 2, act.* Delete the demos, and require an expiry tag. Refresh the dashboard every 15 minutes during business hours. Remove the non-deterministic expression, so that the materialized view refreshes incrementally again.

*Step 3, verify.* Compare the same drivers for the following two weeks, by day, and check that SLOs did not suffer.

*Step 4, prevent.* Budget alert per team, a weekly report of the ten largest increases, and a policy for auto-stop.

*For the CFO:* "₹11.5 lakh of the ₹13 lakh came from three causes that are now fixed. ₹1.5 lakh is business growth. Cost per 1,000 orders is falling." Explain with the unit cost, not with DBUs.

## Lab

1. List the available system schemas: `SHOW SCHEMAS IN system`. An account admin may need to enable access.
2. Write queries for your top 10 jobs by cost, and for jobs whose duration grew by more than 50% in two weeks.
3. Find queries with `waiting_at_capacity_duration_ms > 0`, and queries with spill, in `system.query.history`.
4. Create two alerts: freshness of `silver.orders`, and daily spending above a limit.
5. **Azure option:** enable diagnostic settings to Log Analytics, and run one KQL query. Turn it off afterwards.
6. **Check:** one page with three numbers: health, freshness, and cost per 1,000 orders.

## Decision table

| Question | Look in |
|---|---|
| Why was this query slow? | Query profile, then `system.query.history` |
| Which cluster is oversized? | `system.compute.node_timeline` |
| Who deleted the table? | `system.access.audit` |
| Which jobs break if I drop a column? | `system.access.column_lineage` |
| Which team overspent? | `system.billing.usage` with tags |
| Is an expectation failing more often? | `system.lakeflow.pipeline_events` |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Cost report is double | Prices joined without validity period | Join on time as well |
| Job names missing or old | `jobs` is a change history | Latest row per job |
| Report does not match the invoice | List price, no VM cost, no discount | State the definition; reconcile monthly |
| 200 alerts a day | Alerts on causes | Symptom alerts; delete noise |
| All green, report empty | Only jobs are monitored | Freshness checks on tables |

## Check yourself

**1. (Recall) What is missing from a DBU-only view of classic compute?** Azure VM, disk and network cost.

**2. (Recall) SLI, SLO, SLA?** Measure, target, promise.

**3. (Recall) Do budgets stop workloads?** No, in general they alert. Unity Gateway budgets can block usage.

**4. (Applied) Average CPU is 12% on a 20-node cluster for a two-hour job. What do you try?** Fewer nodes, and check for skew: one busy task with 19 idle nodes looks the same.

**5. (Applied) How do you find unused tables?** Tables without reads in `table_lineage` for 90 days. Announce, archive, then drop.

**6. (Applied) Why use the median instead of the mean for anomaly limits?** One extreme day does not distort it.

**7. (Scenario) A team says its cost tripled "because of the platform". Prove or disprove it.** Compare usage quantity, price and number of runs. Separate volume, rate and efficiency.

**8. (Scenario) The report was late, but all jobs were green.** An upstream file came late, and the job ran on time with old data. Use a trigger on the data, and a freshness alert.

## Interview questions

**1. How would you reduce Databricks cost by 30%?**
*Strong answer:* "Attribute first, because usually a few workloads make most of the bill. Remove waste: idle compute, unused endpoints and tables, too frequent schedules. Then make heavy jobs incremental and fix pruning and skew. Then size and price. I verify each change against SLOs, and report unit cost."
*Follow-up:* "Which change would you refuse?" Weakening retries, monitoring or backups to reach a number.
*Weak answer:* "Use spot instances and smaller clusters."

**2. How do you monitor data quality in production?**
*Strong answer:* "In layers: expectations inside the pipeline, reconciliation with the source, freshness and volume checks on gold, and automatic anomaly detection as a net. Each alert has an owner and an action."
*Follow-up:* "Who owns a failure caused by a source team?" The pipeline owner detects and communicates. The source team fixes. A data contract defines this in advance.
*Weak answer:* "With tests in the pipeline."

**3. Define SLAs for a data platform.**
*Strong answer:* "Per product, with the consumer: when must it be there, how complete, how correct? I offer an SLO that we can meet from measured history, for example 07:00 on 99% of working days, and agree what happens if we miss it. Tiers help: not each table needs the same."
*Follow-up:* "The business wants 99.99%." Show the cost, and ask what an hour of delay costs them.
*Weak answer:* "99.9% uptime."

**4. A job's cost doubled overnight. Investigate.**
*Strong answer:* "Compare runs: number, duration, compute configuration, input volume and SKU. Causes: retries, a data spike or backfill, a plan change, a materialized view that switched to full refresh, or a configuration change, for which I look at the audit log and Git."
*Follow-up:* "The duration is equal, but cost doubled." More or larger nodes, another SKU such as Photon or performance-optimised mode, or a price change.
*Weak answer:* "More data, probably."

**5. How do you allocate the cost of a shared warehouse?**
*Strong answer:* "By query, using attributed cost or execution time per user group, with idle time shown separately and split by share. Perfect fairness is not the goal; a stable rule that teams accept is. If one team dominates, give it its own warehouse."
*Follow-up:* "Is attributed cost exact?" It is an estimate, in Beta, and covers warehouses only.
*Weak answer:* "Divide by the number of teams."

## Recap

- Monitor data products, not only jobs.
- Join prices on their validity period.
- Attribute, remove waste, make incremental, size, then commit.
- Every alert has an owner and an action.
- Tell the business the unit cost.

**Sources:** [System tables](https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/), [Job cost](https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/jobs-cost), [Attributed cost](https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/attributed-cost), [Budgets](https://learn.microsoft.com/en-us/azure/databricks/admin/account-settings/budgets), [Serverless usage policies](https://learn.microsoft.com/en-us/azure/databricks/admin/usage/budget-policies), [Cost best practices](https://learn.microsoft.com/en-us/azure/databricks/lakehouse-architecture/cost-optimization/best-practices), [Diagnostic logs](https://learn.microsoft.com/en-us/azure/databricks/admin/account-settings/audit-log-delivery), [SQL alerts](https://learn.microsoft.com/en-us/azure/databricks/sql/user/alerts/)
