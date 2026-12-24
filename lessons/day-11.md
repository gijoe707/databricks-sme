# Day 11: Lakeflow pipelines (Spark Declarative Pipelines)

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 21–22, Python 21–22), 15 min speaking practice

## Outcomes

You can build a declarative pipeline in SQL and Python, choose correctly between a streaming table and a materialized view, enforce data quality with quarantine, and query the event log.

## Why it matters

Formerly Delta Live Tables, this is now the recommended way to build most pipelines on the platform. The streaming table or materialized view question appears in the official exam guide and in many interviews.

## Lesson

### Declarative and imperative

In imperative code you write each step: read, merge, checkpoint, retry, order. In declarative code you state **what each table should contain**, and the engine works out dependencies, order, parallelism, retries, checkpoints and incremental processing.

Lakeflow pipelines are built on open source **Apache Spark Declarative Pipelines**, with additions such as `AUTO CDC`, which open source does not support. Names you will hear for the same thing: DLT, Delta Live Tables, LDP, SDP.

### Objects

| Object | What it is | Processes each input row |
|---|---|---|
| Streaming table | A Delta table fed by one or more append or CDC flows | Once |
| Materialized view | Stored result of a query, kept correct | As needed to be correct |
| Temporary view | Named logic inside the pipeline; nothing is stored | Each time it is used |
| Flow | The process that loads a target | |

### Streaming table or materialized view

This is the central decision.

| | Streaming table | Materialized view |
|---|---|---|
| Semantics | Handles each input row once | Always equals the query run on current data |
| Source changes (update, delete) | Not reflected; appends only (or use `AUTO CDC`) | Reflected |
| Changed query logic | Old rows keep old logic until a full refresh | Recomputed |
| Joins to a dimension | Uses the dimension as it was when the row was processed | Uses the dimension as it is now |
| Late data | Processed when it arrives | Included correctly |
| Best for | Ingestion, large append-only data, low latency | Aggregations, joins, gold tables |

Two examples settle most cases:

- *Customer 1 moves from Bengaluru to Mumbai. Should last year's orders show the old city?* If yes, process orders once in a **streaming table**. If reports must always use the current city, use a **materialized view**.
- *Kafka keeps data for 7 days.* Never build a materialized view directly on it, because a full refresh would lose older data. Ingest with a **streaming table**.

### Incremental refresh of materialized views

A materialized view does not have to be recomputed fully. On **serverless** pipelines, the engine tries to process only changes. On classic compute, it is fully recomputed on each update.

To help it:

- Enable **row tracking** and **deletion vectors** on source tables.
- Use supported operations. Filters, joins, aggregations, `UNION ALL`, and windows with `PARTITION BY` are supported. Recursive CTEs are not.
- Avoid summing `DOUBLE` columns. Floating-point sums can be non-deterministic and force a full refresh. Use `DECIMAL`.
- Write to sources in small changes. Overwriting a source table each night makes every row a change.

A **refresh policy** can make the refresh fail instead of silently running an expensive full recompute.

### A full pipeline in SQL

*SQL · Not executed here*

```sql
-- Bronze: ingest once
CREATE OR REFRESH STREAMING TABLE bronze.orders_raw
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/kirana_dev/bronze/landing/orders/', format => 'json',
                       schemaHints => 'order_id BIGINT, total_amount DECIMAL(10,2)');

-- Silver: clean once, with quality rules
CREATE OR REFRESH STREAMING TABLE silver.orders (
  CONSTRAINT valid_id      EXPECT (order_id IS NOT NULL)          ON VIOLATION DROP ROW,
  CONSTRAINT valid_amount  EXPECT (total_amount >= 0)             ON VIOLATION DROP ROW,
  CONSTRAINT known_status  EXPECT (status IN ('PLACED','DELIVERED','CANCELLED')),
  CONSTRAINT sane_delivery EXPECT (delivered_ts IS NULL OR delivered_ts >= order_ts) ON VIOLATION FAIL UPDATE
) CLUSTER BY (order_ts, store_id)
AS SELECT order_id, customer_id, store_id, status, total_amount,
          CAST(order_ts AS TIMESTAMP) AS order_ts, CAST(delivered_ts AS TIMESTAMP) AS delivered_ts
FROM STREAM(bronze.orders_raw);

-- Gold: always correct
CREATE OR REFRESH MATERIALIZED VIEW gold.daily_store_revenue
AS SELECT CAST(order_ts AS DATE) AS order_date, store_id,
          COUNT(*) AS orders, SUM(total_amount) AS revenue
FROM silver.orders WHERE status = 'DELIVERED' GROUP BY ALL;
```

### The same ideas in Python

*Python · Not executed here*

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(name="silver.orders", cluster_by=["order_ts", "store_id"])
@dp.expect_all_or_drop({"valid_id": "order_id IS NOT NULL", "valid_amount": "total_amount >= 0"})
def orders():
    return (spark.readStream.table("bronze.orders_raw")
              .withColumn("order_ts", F.col("order_ts").cast("timestamp")))

@dp.materialized_view(name="gold.daily_store_revenue")
def daily_store_revenue():
    return (spark.read.table("silver.orders").where("status = 'DELIVERED'")
              .groupBy(F.to_date("order_ts").alias("order_date"), "store_id")
              .agg(F.sum("total_amount").alias("revenue")))
```

The older module was `import dlt`, with `@dlt.table`. You will meet it in existing code.

> Functions in a pipeline file **define** datasets. Do not call `collect()`, `count()`, `saveAsTable()` or anything with side effects inside them. The engine may evaluate them several times during planning.

Python is useful for generating many similar tables from configuration:

*Python · Not executed here*

```python
SOURCES = {"orders": "json", "payments": "json", "inventory": "csv"}

def make_bronze(name, fmt):
    @dp.table(name=f"bronze.{name}_raw", comment=f"Raw {name}")
    def _t():
        return (spark.readStream.format("cloudFiles").option("cloudFiles.format", fmt)
                  .load(f"/Volumes/kirana_dev/bronze/landing/{name}/"))
for n, f in SOURCES.items():
    make_bronze(n, f)          # a function call binds name and fmt; defining it in the loop body would not
```

### Expectations

| Action | SQL | Python | Result |
|---|---|---|---|
| Warn (default) | `EXPECT (...)` | `@dp.expect` | Row kept, violation counted |
| Drop | `ON VIOLATION DROP ROW` | `@dp.expect_or_drop` | Row removed, count logged |
| Fail | `ON VIOLATION FAIL UPDATE` | `@dp.expect_or_fail` | Update fails and rolls back |

A rule is a SQL Boolean expression on one row. It cannot use a subquery on another table or call external services. To check uniqueness or completeness, define a materialized view that computes the measure and put an expectation on **that**:

*SQL · Not executed here*

```sql
CREATE OR REFRESH MATERIALIZED VIEW silver.dq_orders_unique (
  CONSTRAINT no_duplicates EXPECT (n = 1) ON VIOLATION FAIL UPDATE
) AS SELECT order_id, COUNT(*) AS n FROM silver.orders GROUP BY order_id;
```

**Quarantine.** Dropped rows are only counted, so you cannot inspect them. To keep them, compute the rules once and split the data:

*Python · Not executed here*

```python
RULES = {"valid_id": "order_id IS NOT NULL", "valid_amount": "total_amount >= 0"}
BAD = "NOT (" + " AND ".join(f"coalesce({r}, false)" for r in RULES.values()) + ")"

@dp.temporary_view
def orders_checked():
    return spark.readStream.table("bronze.orders_raw").withColumn("_bad", F.expr(BAD))

@dp.table(name="silver.orders")
def good():       return spark.readStream.table("orders_checked").where("NOT _bad").drop("_bad")

@dp.table(name="silver.orders_quarantine")
def quarantine(): return spark.readStream.table("orders_checked").where("_bad")
```

The `coalesce` matters. If `total_amount` is NULL, `total_amount >= 0` is NULL, not false. Without `coalesce`, `NOT NULL` is also NULL, and the row would appear in **neither** table.

### Modes and refresh types

| Setting | Meaning |
|---|---|
| Triggered | Process what is available, then stop |
| Continuous | Keep running |
| Development mode | Reuses compute and does not retry, for fast debugging |
| Production mode | Restarts compute on specific errors and retries |
| Refresh | Process new data |
| **Full refresh** | Clears and reprocesses from the source |

A full refresh on a streaming table whose source no longer has the old data **permanently loses it**. Protect bronze with the table property `pipelines.reset.allowed = false`.

**Real-time mode** is also available in pipelines. It needs continuous mode and `spark.databricks.streaming.realTimeMode.enabled = true`.

### Editions and compute

Pipelines need the Premium plan. Classic pipelines have Core, Pro and Advanced editions; CDC needs Pro or Advanced, and expectations need Advanced. Serverless pipelines include the features, scale automatically and allow incremental refresh, so they are the default choice.

### The event log

The event log records progress, data quality, lineage and audit events. The documentation now recommends the `system.lakeflow.pipeline_events` system table for all pipelines in a region.

*SQL · Not executed here*

```sql
-- Quality results per dataset for one pipeline
SELECT timestamp, e.dataset, e.name AS expectation, e.passed_records, e.failed_records
FROM (
  SELECT timestamp, explode(from_json(details:flow_progress.data_quality.expectations,
     'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS e
  FROM event_log('<pipeline-id>') WHERE event_type = 'flow_progress')
WHERE e.failed_records > 0 ORDER BY timestamp DESC;
```

By default only the pipeline's run-as user can query it directly.

### When not to use a pipeline

- Non-tabular outputs, or complex control flow with external calls.
- Several jobs must write to the same target. A pipeline's table is owned by that pipeline.
- Very fine control of `MERGE`, or of when each step runs.
- A stable existing job with no quality or maintenance problem.

## Learn by example

**Problem.** `gold.daily_store_revenue` is a streaming table with an aggregation. A cancellation arriving two days later does not reduce the old day's revenue.

**Naive solution.** Run a full refresh every night.

**What goes wrong.** It reprocesses three years of orders every night. And because bronze retention is 90 days, one night the refresh silently deletes the older history.

**Improved solution.** The requirement is "always reflect current truth", so the object must be a materialized view. Test the logic by comparing before and after a cancellation:

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
v1 = spark.createDataFrame([(1, "2026-11-01", "DELIVERED", 100), (2, "2026-11-01", "DELIVERED", 50)],
                           "order_id int, d string, status string, amt int")
gold = lambda df: df.where("status = 'DELIVERED'").groupBy("d").agg(F.sum("amt").alias("revenue"))
append_once = gold(v1)                                             # what a process-once table remembers
v2 = v1.withColumn("status", F.when(F.col("order_id") == 2, "CANCELLED").otherwise(F.col("status")))
print("process-once result :", append_once.first()["revenue"])
print("materialized view   :", gold(v2).first()["revenue"])
```

**Output (from an actual run)**

```text
process-once result : 150
materialized view   : 100
```

`silver.orders` must hold the **current** state of each order for this to work, which needs CDC processing instead of append. That is tomorrow's topic.

## Lab

1. Create a pipeline with the SQL above against your landing volume.
2. Add three bad records. Check the pass and fail counts in the pipeline UI.
3. Add the quarantine pattern and prove that `silver + quarantine = bronze`.
4. Change the silver query and run a normal refresh. Confirm that old rows are unchanged. Then run a full refresh on silver only.
5. **Check:** in the event log, find whether the materialized view was refreshed incrementally or fully (`planning_information`).

## Decision table

| Dataset | Object |
|---|---|
| Files or events, first landing | Streaming table |
| Append-only clean-up | Streaming table |
| Current state from CDC | Streaming table with `AUTO CDC` |
| Aggregation or join for BI | Materialized view |
| Reused logic, not queried by users | Temporary view |
| Small lookup | Materialized view |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Streaming table fails: source has updates or deletes | Source is not append-only | `AUTO CDC`, a materialized view, or `skipChangeCommits` |
| Materialized view always does a full recompute | Classic compute, unsupported expression, missing row tracking, or overwritten source | Check planning details in the event log |
| Rows missing from both good and quarantine tables | NULL in a rule | `coalesce(rule, false)` |
| History vanished | Full refresh after source retention expired | `pipelines.reset.allowed = false` |
| Table already managed by another pipeline | One owner per table | Merge the flows into one pipeline |

## Check yourself

**1. (Recall) How many times does a streaming table process an input row?** Once.

**2. (Recall) What are the three expectation actions?** Warn, drop and fail.

**3. (Recall) What compute is needed for incremental materialized view refresh?** Serverless.

**4. (Applied) Daily totals must include late corrections. Which object?** A materialized view.

**5. (Applied) Can an expectation check that `customer_id` exists in another table?** Not directly. Join first, then put an expectation on the joined result.

**6. (Applied) Why should `SUM` use `DECIMAL` in a materialized view?** Floating-point sums can be non-deterministic and force a full refresh. `DECIMAL` is also correct for money.

**7. (Scenario) You fix a bug in silver parsing. How do you repair two years of data?** Full refresh silver if bronze still has the data. Otherwise, backfill with a one-time flow. Materialized views in gold then update themselves.

**8. (Scenario) A pipeline fails at night because of one bad record. What would you change?** Decide whether that rule deserves `FAIL`. Usually quarantine the row and alert on the rate, and keep `FAIL` for conditions that would corrupt finance data.

## Interview questions

**1. Streaming table or materialized view?**
*Strong answer:* "I ask whether the result must reflect changes to data already processed. If yes, it is a materialized view, because its definition is equality with the query on current data. If each row should be handled once, it is a streaming table: ingestion, append-only transformations and low latency. Joins show it well: a streaming table freezes the dimension value at processing time."
*Follow-up:* "Is a materialized view expensive?" Not necessarily. On serverless with row tracking it is often incremental. I would check the event log to see which technique was used.
*Weak answer:* "Streaming tables for streaming, materialized views for batch."

**2. Why use declarative pipelines instead of notebooks with `MERGE`?**
*Strong answer:* "We stop maintaining dependency order, checkpoints, retries, schema handling and quality metrics ourselves. The cost is less control and one owner per table. For standard bronze-silver-gold flows it removes a lot of code. For unusual logic I still use jobs."
*Follow-up:* "How do you migrate?" One target at a time, running in parallel and comparing results, starting where maintenance hurts most.
*Weak answer:* "It is newer and recommended."

**3. How do you implement data quality?**
*Strong answer:* "In levels. Structural rules fail or quarantine at silver. Business rules warn and are tracked. Set-level checks such as uniqueness and row-count change run on aggregates. Every rejected row goes to quarantine with a reason, somebody owns that table, and the alert is on the failure *rate*, not on a single row."
*Follow-up:* "Who fixes quarantined data?" The producer, ideally through a data contract. We replay after the fix.
*Weak answer:* "I use expectations with drop."

**4. A materialized view that took 2 minutes now takes 50. Why?**
*Strong answer:* "It probably moved from incremental to full recompute. I would look at the planning information in the event log. Common reasons: somebody changed the query to use a non-deterministic function, a source is now overwritten daily, or the changed share of data is so large that a full recompute is cheaper."
*Follow-up:* "How do you stop it from happening silently?" A refresh policy that fails instead of recomputing, and an alert on duration.
*Weak answer:* "The data grew."

**5. What are the risks of a full refresh?**
*Strong answer:* "Cost, time, and permanent data loss when the source no longer holds the history. I block resets on bronze, limit full refresh to selected tables, and treat it as a change that needs approval in production."
*Follow-up:* "Consumers during the refresh?" Tell them, or build a parallel table and switch, because results can be incomplete while it reloads.
*Weak answer:* "It just reloads the data."

## Recap

- Streaming table: each row once. Materialized view: always equals its query.
- Ingestion uses streaming tables; gold usually uses materialized views.
- Serverless, row tracking and `DECIMAL` help incremental refresh.
- Quarantine with `coalesce(rule, false)` so that no row disappears.
- Full refresh can destroy history.

**Sources:** [Pipelines](https://learn.microsoft.com/en-us/azure/databricks/ldp/), [Streaming tables](https://learn.microsoft.com/en-us/azure/databricks/ldp/concepts/streaming-tables), [Materialized views](https://learn.microsoft.com/en-us/azure/databricks/ldp/concepts/materialized-views), [Incremental refresh](https://learn.microsoft.com/en-us/azure/databricks/ldp/incremental-refresh), [Expectations](https://learn.microsoft.com/en-us/azure/databricks/ldp/expectations), [Event log](https://learn.microsoft.com/en-us/azure/databricks/ldp/monitor-event-logs), [Real-time mode](https://learn.microsoft.com/en-us/azure/databricks/ldp/real-time)
