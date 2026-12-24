# Day 13: Lakeflow Jobs and data modelling

**Time:** 6 hours. Block 1: orchestration (lesson, lab). Block 2: modelling (lesson, exercise) and drills (SQL 25–26, Python 25–26)

## Outcomes

You can design a job that is safe to rerun, use control flow, repair failures and run backfills. You can also choose and defend a data model for analytics.

## Why it matters

Orchestration questions reveal whether you have been on call. Modelling questions reveal whether you think about the people who use the data. Senior candidates often prepare Spark and neglect both.

## Lesson, part 1: Lakeflow Jobs

### Structure

A **job** contains **tasks** arranged as a directed acyclic graph. Task types include notebook, Python script, Python wheel, SQL, pipeline, dbt, JAR, `Run job`, `If/else` and `For each`.

| Trigger | Use |
|---|---|
| Schedule | Fixed times |
| **Table update** | Run when source tables change |
| **File arrival** | Run when files land in a Unity Catalog location |
| Job completion (Beta) | Run after upstream jobs |
| Model update | ML deployment workflows |
| Continuous | Always keep one run active |
| Manual or API | External orchestrators, backfills |

A job can have up to five triggers. A useful combination is a table update trigger, with a schedule as a safety net.

> Prefer data-driven triggers to schedules. "Run at 03:00 because the upstream usually finishes at 02:30" works until the night it finishes at 03:10, and then you publish incomplete data with a green status.

### Control flow

*YAML · Not executed here*

```yaml
resources:
  jobs:
    daily_sales:
      name: daily_sales
      max_concurrent_runs: 1
      parameters:
        - {name: run_date, default: "{{job.start_time.iso_date}}"}
      tasks:
        - task_key: check_source
          notebook_task: {notebook_path: ../src/check_source.py}
        - task_key: has_rows
          depends_on: [{task_key: check_source}]
          condition_task: {op: GREATER_THAN, left: "{{tasks.check_source.values.row_count}}", right: "0"}
        - task_key: load_regions
          depends_on: [{task_key: has_rows, outcome: "true"}]
          for_each_task:
            inputs: "{{tasks.check_source.values.regions}}"
            concurrency: 4
            task:
              task_key: load_one_region
              max_retries: 2
              notebook_task:
                notebook_path: ../src/load_region.py
                base_parameters: {region: "{{input}}", run_date: "{{job.parameters.run_date}}"}
        - task_key: notify_failure
          depends_on: [{task_key: load_regions}]
          run_if: AT_LEAST_ONE_FAILED
          notebook_task: {notebook_path: ../src/notify.py}
```

*Python · Not executed here*

```python
# check_source.py: pass small values to later tasks
rows = spark.table("kirana_dev.bronze.orders_raw").where(f"order_date = '{run_date}'").count()
dbutils.jobs.taskValues.set(key="row_count", value=rows)
dbutils.jobs.taskValues.set(key="regions", value=["South", "West", "North"])
```

**Run-if conditions:** all succeeded (default), at least one succeeded, none failed, all done, at least one failed, all failed. Use *all done* for clean-up tasks.

Task values are for small control data such as counts and lists. Pass real data through tables.

### Idempotency

A production task will be run twice one day, because of a retry, a repair or a person. Design each task so that this is harmless.

| Pattern | Code | When |
|---|---|---|
| Replace a slice | `INSERT INTO t REPLACE WHERE order_date = '2026-11-01' SELECT ...` | The batch owns a complete slice |
| Upsert | `MERGE` on a business key | Changes |
| Checkpointed stream | `availableNow` | Append sources |
| Full rebuild | `CREATE OR REPLACE TABLE ... AS SELECT` | Small tables |

Two habits break idempotency: `current_date()` inside transformation code, and `INSERT INTO` without a guard. Pass `run_date` as a **parameter**, so that a rerun next week still processes the intended day.

### Failure handling

- **Retries** are for transient faults: network, spot loss, throttling. Do not retry a data quality failure. It fails three times and delays the alert.
- **Timeouts and duration warnings** catch hung tasks.
- **Repair run** reruns only failed and skipped tasks, with the same or overridden parameters. It works only if tasks are idempotent.
- **Queueing and concurrency:** set `max_concurrent_runs: 1` for jobs that write to the same target.

### Backfills

Backfilling 90 days:

1. Parameterise by date, and make each date independent.
2. Run as a `For each` over dates with limited concurrency, on separate compute.
3. Write with `REPLACE WHERE`, so that each date can be repeated.
4. Pause the daily job, or prove that it cannot touch the same slices.
5. Validate a sample before running all 90 days.

If days depend on each other (running balances), run them in order.

### Jobs or Airflow or ADF

Use Lakeflow Jobs when most work runs on Databricks: it is included, has no infrastructure and understands tables. Use Airflow or ADF when the workflow spans many systems, and let it trigger Databricks **jobs**.

## Lesson, part 2: Data modelling

### Start with grain

**Grain** is the meaning of one row. State it before anything else: "one row per order line". Most modelling errors are two grains in one table, such as an order-level delivery fee stored on each line and then summed.

### Dimensional modelling (Kimball)

- **Fact tables** record events and measurements: long, narrow, growing.
- **Dimension tables** describe who, what, where and when: shorter, wide, changing slowly.
- A **star schema** joins facts directly to denormalised dimensions. A **snowflake schema** normalises dimensions further; it saves little storage and costs joins.

```text
             dim_date
                |
dim_customer - fct_order_line - dim_product
                |
             dim_store
```

| Fact type | Example | Notes |
|---|---|---|
| Transaction | Order line | Most common |
| Periodic snapshot | Daily stock per store and product | Semi-additive: never sum stock across days |
| Accumulating snapshot | One row per order, with placed, packed, picked up and delivered times | Updated as the process advances |
| Factless | Promotion coverage | Records that something happened |

**Additivity** matters. Revenue is additive. Stock is semi-additive (sum across stores, not across days). Ratios are non-additive: store the numerator and denominator, and divide at query time.

**Surrogate keys** are keys that you generate, for example with `GENERATED ALWAYS AS IDENTITY` or a hash. They allow several versions of a customer (SCD2) and isolate you from changes in source keys.

**Conformed dimensions** are shared between facts, so that "South zone" means the same in sales and in inventory.

### Other approaches

| Model | Idea | Fits | Costs |
|---|---|---|---|
| Kimball star | Facts and dimensions | BI, gold layer | Design effort |
| Data Vault | Hubs (keys), links (relationships), satellites (attributes with history) | Many sources, strict audit, frequent source change | Many joins; needs a presentation layer |
| One Big Table | Everything denormalised | A single use case, ML features | Updates are hard; definitions drift |
| Third normal form | Entities, no redundancy | Silver, operational systems | Joins |

A common and defensible combination: silver in normalised, source-aligned entities; gold as stars; a few wide tables for specific consumers.

### Modelling on the lakehouse

- Columnar storage makes wide dimensions cheap, because queries read only the needed columns.
- `PRIMARY KEY` and `FOREIGN KEY` constraints are **informational**. They are not enforced. They document the model, help BI tools and, with `RELY`, allow the optimiser to remove joins.
- `NOT NULL` and `CHECK` constraints **are** enforced.
- Cluster facts by date and the most filtered dimension key.
- Put metric definitions in **metric views** (Day 19), so that "net revenue" has one definition.

*SQL · Not executed here*

```sql
CREATE TABLE gold.dim_customer (
  customer_sk BIGINT GENERATED ALWAYS AS IDENTITY,
  customer_id INT NOT NULL, name STRING, city STRING,
  valid_from TIMESTAMP NOT NULL, valid_to TIMESTAMP, is_current BOOLEAN NOT NULL,
  CONSTRAINT pk_dim_customer PRIMARY KEY (customer_sk));

CREATE TABLE gold.fct_order_line (
  order_id INT NOT NULL, order_date DATE NOT NULL,
  customer_sk BIGINT, product_sk BIGINT, store_sk BIGINT,
  quantity INT, line_amount DECIMAL(12,2),
  CONSTRAINT fk_customer FOREIGN KEY (customer_sk) REFERENCES gold.dim_customer (customer_sk),
  CONSTRAINT positive_qty CHECK (quantity > 0)
) CLUSTER BY (order_date, store_sk);
```

**Unknown members.** If a fact arrives before its dimension row, do not drop it and do not store NULL. Point it at a reserved row such as `-1, 'Unknown'`, and repair it when the dimension arrives. Totals then stay correct.

## Learn by example

**Problem.** A dashboard shows average delivery time and revenue by month and city. Two teams report different November numbers.

**Naive solution.** One wide table, `gold.orders_everything`, with product, customer and payment columns for each order line.

**What goes wrong.** Mixed grain. `delivery_minutes` repeats on each line, so large baskets weigh more. `total_amount` repeats too, so its sum is inflated.

*SQL · Tested on local Spark*

```sql
WITH wide AS (                     -- order-level values repeated on each line
  SELECT o.order_id, o.total_amount, timestampdiff(MINUTE, o.order_ts, o.delivered_ts) AS minutes,
         i.product_id, i.quantity * i.unit_price AS line_amount
  FROM orders o JOIN order_items i USING (order_id) WHERE o.status = 'DELIVERED')
SELECT 'wide table'   AS source, SUM(total_amount) AS revenue, ROUND(AVG(minutes), 2) AS avg_minutes FROM wide
UNION ALL
SELECT 'order grain', SUM(total_amount), ROUND(AVG(timestampdiff(MINUTE, order_ts, delivered_ts)), 2)
FROM orders WHERE status = 'DELIVERED';
```

**Output (from an actual run)**

| source | revenue | avg_minutes |
|---|---|---|
| wide table | 19302.00 | 19.89 |
| order grain | 10691.00 | 20.27 |

**Improved solution.** Two facts, each with one grain: `fct_order` (delivery time, fee, status) and `fct_order_line` (quantity, line amount), sharing conformed dimensions. Revenue has one source, and average delivery time is computed on one row per order.

## Lab

1. Turn your notebooks into a job with four tasks: check, load (For each region), aggregate, notify on failure.
2. Make the load task fail for one region. Repair the run. Confirm that only the failed iteration and its dependants ran.
3. Run the job for the same date twice. Row counts must not change.
4. Draw the star schema for KiranaKart. Include delivery performance and stock. Write the grain of each fact in one sentence.
5. **Check:** every measure in your model is labelled additive, semi-additive or non-additive.

## Decision table

| Need | Choose |
|---|---|
| Same logic for many inputs | `For each` |
| Skip work when there is no data | `If/else` on a task value |
| Clean-up regardless of the result | Run if: all done |
| Reuse a workflow | `Run job` task |
| History of prices for reporting | SCD2 dimension |
| Stock level by day | Periodic snapshot fact |
| Time between process steps | Accumulating snapshot fact |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Rerun duplicates a day | Plain append | `REPLACE WHERE` or `MERGE` |
| Backfill writes everything to today's date | `current_date()` in code | `run_date` parameter |
| Two runs corrupt a table | Overlapping runs | `max_concurrent_runs: 1` |
| Late alert | Retrying deterministic failures | Retry only transient errors |
| Averages differ between reports | Mixed grain | One grain per fact |

## Check yourself

**1. (Recall) What is a repair run?** A rerun of only the failed and skipped tasks of a job run.

**2. (Recall) What does "grain" mean?** What one row represents.

**3. (Recall) Which constraints does Databricks enforce?** `NOT NULL` and `CHECK`. Primary and foreign keys are informational.

**4. (Applied) Is stock on hand additive?** Semi-additive: across stores and products, but not over time.

**5. (Applied) A clean-up task must run even after failure. Which setting?** Run if: all done.

**6. (Applied) How do you store a conversion rate in gold?** Store conversions and visits, and compute the ratio at query time or in a metric view.

**7. (Scenario) An upstream job is late twice a month, and yours runs on a schedule. Fix it.** Trigger on table update, check freshness before processing, and keep a scheduled trigger that alerts if data has not arrived.

**8. (Scenario) A product manager wants one table "with everything". Response?** Ask which questions it must answer. Offer a star with metric views, or a wide table for that one use at a stated grain.

## Interview questions

**1. How do you design a pipeline to be rerun safely?**
*Strong answer:* "Every task takes its date or range as a parameter, writes a deterministic slice or merges by key, and has no side effects outside its transaction. External notifications come last and carry an idempotency key. I test it by running each task twice in CI and comparing the results."
*Follow-up:* "What if the source changed between runs?" Then results may correctly differ. For reproducibility, read a fixed version of the source.
*Weak answer:* "I delete and reload."

**2. A 40-task job failed at task 31. Walk me through it.**
*Strong answer:* "Look at impact first: which consumers are waiting, and by when? Read the error and decide whether it is transient, data or code. If it is transient, repair. If it is data, quarantine or fix it, then repair with the same parameters. If it is code, fix and deploy through CI, then repair. Tell consumers early. Afterwards, prevent it from recurring."
*Follow-up:* "Can you repair with new code?" A repair runs the current task definition, so with Git-pinned sources I check which commit the run uses.
*Weak answer:* "Rerun the job."

**3. Star schema or One Big Table on a lakehouse?**
*Strong answer:* "Star for shared analytics, because dimensions change once in one place and metrics stay consistent. One Big Table for a single, performance-sensitive consumer or ML features. Columnar storage reduces the storage argument, but not the consistency argument."
*Follow-up:* "Joins are slow." Broadcast the dimensions, cluster the facts, and check whether that is still true.
*Weak answer:* "One Big Table, because joins are expensive in Spark."

**4. Explain Data Vault. Would you use it?**
*Strong answer:* "Hubs hold business keys, links hold relationships, and satellites hold attributes with history. New sources add satellites without changing existing tables, and loads run in parallel. I would use it with many overlapping sources and strict audit needs. For most companies the number of joins and the learning cost are not justified, and they still need stars on top."
*Follow-up:* "Where does it sit in medallion?" Silver, with gold as stars.
*Weak answer:* "It is a modern alternative to Kimball."

**5. How do you handle late-arriving dimensions?**
*Strong answer:* "Load the fact with an 'unknown' or inferred member, so that totals are right. When the dimension arrives, update the inferred row, so the surrogate key stays valid. A daily check reports facts that are still unknown after a day."
*Follow-up:* "Why not wait?" Waiting blocks correct data because of a few rows.
*Weak answer:* "Use an inner join."

## Recap

- Trigger on data, not on hope.
- `run_date` is a parameter; a rerun must be harmless.
- Retry transient faults only; repair the rest.
- State the grain first, and keep one grain per fact.
- Primary and foreign keys are information, not enforcement.

**Sources:** [Lakeflow Jobs](https://learn.microsoft.com/en-us/azure/databricks/jobs/), [Triggers](https://learn.microsoft.com/en-us/azure/databricks/jobs/triggers), [For each](https://learn.microsoft.com/en-us/azure/databricks/jobs/for-each), [Run if](https://learn.microsoft.com/en-us/azure/databricks/jobs/run-if), [Repair](https://learn.microsoft.com/en-us/azure/databricks/jobs/repair-job-failures), [Bundle task types](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/job-task-types)
