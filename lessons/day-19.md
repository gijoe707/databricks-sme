# Day 19: Databricks SQL and business intelligence

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 37–38, Python 37–38), 15 min speaking practice

## Outcomes

You can size a SQL warehouse, tune concurrency, define metrics once in a metric view, set up Genie so that its answers can be trusted, and connect Power BI properly.

## Why it matters

This is where the business sees your work. A perfect pipeline behind a slow dashboard counts as a failure. It is also where one badly sized warehouse can cost more than all your ETL.

## Lesson

### Sizing: two separate questions

| Problem | Symptom | Fix |
|---|---|---|
| One query is slow, with spill to disk | Long execution time | **Cluster size** (scale up): Small to Medium |
| Many queries wait | Queue time, peak queued queries above 0 | **More clusters** (scale out) |
| Query scans too much | Files read is close to total | Fix the layout or the query, not the warehouse |

For pro and classic warehouses, the documentation recommends about **one cluster per 10 concurrent queries**. Serverless warehouses use intelligent workload management, which admits and scales by prediction.

Always ask whether a slow query was *waiting* or *working*. Teams often double the cluster size to fix a queue, which doubles the price of each cluster and leaves the queue in place.

**Auto-stop.** Serverless starts in seconds, so set auto-stop to 5 to 10 minutes. Pro and classic take minutes to start, so a longer setting is reasonable.

**Separate warehouses** by workload: BI, ad hoc analysis and ETL. Then an analyst's cross join does not freeze the CEO's dashboard, and you can see the cost of each.

### Three caches

| Cache | Scope | Invalidated |
|---|---|---|
| Query result cache | Identical query, unchanged data | When a table changes |
| Disk cache | Data files on the warehouse's SSD | When the warehouse stops or files change |
| Materialized view | You define it | On refresh |

`current_timestamp()` in a query prevents result caching. Truncating to the hour or using a date restores it.

### Serving options by latency

| Need | Use |
|---|---|
| Reports, seconds | Serverless SQL warehouse, gold tables |
| Fixed heavy aggregations | Materialized view |
| Sub-second analytics, hundreds to thousands of users | **Lakehouse//RT**, also written Lakehouse Real-Time (Public Preview) |
| Millisecond lookups by key, with writes | **Lakebase** (Day 22) |

Lakehouse//RT is a serverless warehouse type for selective `SELECT` queries. It does not run ETL, writes or large joins, and an existing warehouse cannot be converted to it.

### Metric views: define a metric once

If "net revenue" is written in 12 dashboards, there will be 12 versions. A **metric view** stores measures and dimensions in Unity Catalog. The user chooses the grouping at query time.

*SQL · Not executed here*

```sql
CREATE OR REPLACE VIEW kirana_prod.gold.sales_metrics WITH METRICS LANGUAGE YAML AS
$$
  version: 1.1
  comment: "Delivered sales. Owner: finance-data"
  source: kirana_prod.silver.orders
  joins:
    - name: store
      source: kirana_prod.silver.stores
      'on': source.store_id = store.store_id
      rely:
        at_most_one_match: true
  filter: source.status = 'DELIVERED'
  fields:
    - name: Order Date
      expr: CAST(source.order_ts AS DATE)
    - name: Zone
      expr: store.zone
  measures:
    - name: Net Revenue
      expr: SUM(source.total_amount)
    - name: Active Customers
      expr: COUNT(DISTINCT source.customer_id)
    - name: Revenue per Customer
      expr: SUM(source.total_amount) / COUNT(DISTINCT source.customer_id)
$$;

SELECT `Zone`, MEASURE(`Net Revenue`), MEASURE(`Revenue per Customer`)
FROM kirana_prod.gold.sales_metrics GROUP BY ALL;
```

Why an ordinary view cannot do this: a view fixes its `GROUP BY`. Re-aggregating its output is wrong for ratios and distinct counts:

*SQL · Tested on local Spark*

```sql
WITH by_store AS (
  SELECT s.zone, o.store_id, SUM(total_amount) / COUNT(DISTINCT customer_id) AS rev_per_customer
  FROM orders o JOIN stores s USING (store_id) WHERE status = 'DELIVERED' GROUP BY ALL),
correct AS (
  SELECT s.zone, SUM(total_amount) / COUNT(DISTINCT customer_id) AS rev_per_customer
  FROM orders o JOIN stores s USING (store_id) WHERE status = 'DELIVERED' GROUP BY ALL)
SELECT c.zone, ROUND(AVG(b.rev_per_customer), 2) AS average_of_averages, ROUND(MAX(c.rev_per_customer), 2) AS correct
FROM correct c JOIN by_store b USING (zone) GROUP BY c.zone ORDER BY c.zone;
```

**Output (from an actual run)**

| zone | average_of_averages | correct |
|---|---|---|
| North | 1514.50 | 1514.50 |
| South | 834.08 | 867.40 |
| West | 1108.33 | 1108.33 |

The South zone differs, because it has two stores with different customer counts. The other zones have one store each and match by accident. That is why such bugs survive testing.

Metric views can be **materialised**, so that common groupings are precomputed and queries are rewritten to use them.

### AI/BI dashboards and alerts

Dashboards combine datasets, charts, filters and cross-filtering. Publish them with embedded credentials (viewers see the publisher's data) or with the viewer's own permissions. **Choose deliberately**: embedded credentials bypass row-level rules for viewers.

**Alerts** run a query on a schedule and notify when a condition is met. Useful examples: a table is not fresh, quarantine rate exceeds 2%, daily spend exceeds a budget. In a job, an alert result can also decide which branch runs.

### Genie

Genie lets people ask questions in plain language. Current names: **Genie One** is the business user interface, **Genie Agents** (formerly Genie spaces) are domain-specific setups built by data teams, and **Genie Code** is the assistant for developers.

Accuracy depends on your preparation:

1. A few well-modelled gold tables or metric views, not 80 raw tables.
2. Column comments that say what a value means, including units and codes.
3. Declared primary and foreign keys.
4. Example questions with verified SQL.
5. Instructions for company terms: "active customer means at least one delivered order in 30 days".
6. A set of 20 to 50 test questions, rerun after each change.

Genie respects Unity Catalog permissions. It can still produce a confident wrong answer, so show the generated SQL and mark answers that use verified logic.

### Power BI

| Mode | How | Choose when |
|---|---|---|
| Import | Copies data into Power BI | Small models, fastest visuals |
| **DirectQuery** | Sends SQL to the warehouse for each visual | Large or fresh data |
| Composite | Dimensions in dual or import mode, facts in DirectQuery | Usual enterprise answer |

Tips that matter in practice:

- One report page can send 20 queries. Ten users opening it create 200. Size for that.
- Use single sign-on, so that Unity Catalog row filters apply per user. With a shared service account, everyone sees the same data.
- Import copies data out of Unity Catalog's control. Row-level rules must then be repeated in Power BI.
- Enable "assume referential integrity" when it is true, so that Power BI uses inner joins.
- Metric views can be published to Power BI as semantic models, and a Power BI task in Lakeflow Jobs can refresh the model after the pipeline.

### SQL features worth knowing

SQL scripting (`BEGIN ... END`, loops, exception handlers), stored procedures, recursive CTEs, `EXECUTE IMMEDIATE`, pipe syntax (`|>`), session variables, and multi-statement transactions on tables with catalog commits. They make migration from T-SQL and PL/SQL much easier.

*SQL · Tested on local Spark*

```sql
WITH RECURSIVE chain (rider_id, name, manager_id, level, path) AS (
  SELECT rider_id, name, manager_id, 1, name FROM riders WHERE manager_id IS NULL
  UNION ALL
  SELECT r.rider_id, r.name, r.manager_id, c.level + 1, concat(c.path, ' > ', r.name)
  FROM riders r JOIN chain c ON r.manager_id = c.rider_id)
SELECT level, name, path FROM chain ORDER BY path;
```

**Output (from an actual run)**

| level | name | path |
|---|---|---|
| 1 | Manoj | Manoj |
| 2 | Farhan | Manoj > Farhan |
| 3 | Gopal | Manoj > Farhan > Gopal |
| 2 | Harish | Manoj > Harish |
| 3 | Jatin | Manoj > Harish > Jatin |
| 2 | Sunil | Manoj > Sunil |
| 3 | Lakshmi | Manoj > Sunil > Lakshmi |
| 4 | Omkar | Manoj > Sunil > Lakshmi > Omkar |

## Learn by example

**Problem.** KiranaKart's morning dashboard takes 90 seconds. The team proposes moving from a Medium to an X-Large warehouse, which costs four times more per hour.

**Investigation.** The query profile shows 71 seconds queued and 19 seconds running. At 09:00, 45 store managers open a page with 14 visuals: 630 queries within a minute. The warehouse has a maximum of 2 clusters.

**Improved solution, in order of cost:**

1. **Reduce the queries.** All visuals use the same daily aggregate. Move it to a materialized view, and replace `current_timestamp()` with `current_date()` so that the result cache works.
2. **Scale out, not up.** Raise the maximum to 6 clusters. They are used for 20 minutes a day.
3. **Reduce the size.** Queries on the materialized view do not spill, so Small is enough.

Expected result: load time in a few seconds, at a lower cost than today. Verify by comparing queue time and total DBUs for a week before and after. The proposed X-Large would have cut the 19 seconds and left the 71.

## Lab

1. Create the metric view on your tables (or on the sample data saved as tables). Query it by zone, by month and with no grouping.
2. Run the same query twice, and find "result cache" in the query profile. Add `current_timestamp()` and compare.
3. Build a dashboard with three visuals and one filter. Publish it with viewer credentials.
4. Create an alert that fires when `silver.orders` has no rows for today.
5. Create a Genie agent on two tables. Ask 10 questions, then improve comments and instructions for those that failed.
6. **Check:** find your queries' queue and execution time in `system.query.history`.

## Decision table

| Need | Choose |
|---|---|
| Same metric in many tools | Metric view |
| Heavy aggregation, scheduled freshness | Materialized view |
| Business users with open questions | Genie Agent on curated tables |
| Pixel-perfect enterprise reports | Power BI |
| Embedded, fast analytics for thousands | Lakehouse//RT, or Lakebase for key lookups |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Slow at 09:00, fast at noon | Queueing | More clusters; fewer queries |
| Bill grows, few queries | Auto-stop too long, or a dashboard refreshing all night | Short auto-stop; limit schedules |
| Two dashboards, two revenues | Metric defined twice | Metric view |
| Viewers see data they should not | Embedded credentials | Viewer credentials with row filters |
| Genie picks the wrong column | Poor names and comments | Curate; add verified examples |

## Check yourself

**1. (Recall) Queue time is high. Scale up or out?** Out: more clusters.

**2. (Recall) What does `MEASURE()` do?** Evaluates a metric view's measure at the query's grouping.

**3. (Recall) Which warehouse type has intelligent workload management?** Serverless.

**4. (Applied) A query spills 200 GB. What do you change?** Reduce data and fix joins first, then a larger cluster size.

**5. (Applied) Why can you not average store-level "revenue per customer" to get zone level?** The denominators differ, and customers may appear in several stores.

**6. (Applied) Power BI with import mode: do Unity Catalog row filters protect viewers?** Not after import. The data was read by the refresh identity.

**7. (Scenario) The CFO's number differs from the dashboard by 2%.** Compare definitions first: status filter, time zone, refunds, refresh time. Then compare rows. Move the agreed definition into a metric view.

**8. (Scenario) Leadership wants Genie on all 900 tables next week.** Propose one domain with 5 to 8 curated tables, a set of test questions and an accuracy target, then expand.

## Interview questions

**1. How do you size a SQL warehouse?**
*Strong answer:* "Size and count are separate. I choose size by the heaviest important query: the smallest size without spill that meets the target. I choose the number of clusters by peak concurrency, about 10 queries each on pro, and let serverless manage admission. Then I look at queue time, spill and idle time after a week."
*Follow-up:* "Is X-Large more expensive for the same work?" Not always. If it finishes in a quarter of the time, it costs about the same. For queries that do not scale, it wastes money.
*Weak answer:* "Start with Medium and increase it if it is slow."

**2. How do you guarantee that everyone reports the same revenue?**
*Strong answer:* "One owner, one definition in a metric view, used by dashboards, Power BI and Genie. Changes go through review. Certified objects are tagged, and raw tables are not exposed to report builders."
*Follow-up:* "Marketing wants another definition." Then it is another metric with another name. Conflict comes from one name with two meanings.
*Weak answer:* "Document it in a wiki."

**3. DirectQuery or import?**
*Strong answer:* "Import for small, stable models that need instant visuals. DirectQuery for large or fresh data and for per-user security through single sign-on. Usually composite: dimensions cached, facts live. I check how many queries one page creates before I promise performance."
*Follow-up:* "DirectQuery is slow." Fewer visuals, materialized views, clustering, warm warehouse, and referential integrity settings.
*Weak answer:* "DirectQuery, because it is real time."

**4. How would you make natural-language querying reliable?**
*Strong answer:* "Treat it as a data product. Narrow scope, curated tables, comments, keys, metric views, verified examples, and a test set with an accuracy measure. Show the SQL, collect feedback, and restrict it to governed data. I would not launch without a test set."
*Follow-up:* "What accuracy is enough?" It depends on the decision. For exploration, high with visible SQL. For statutory reports, do not use it.
*Weak answer:* "The model is good enough now."

**5. A dashboard needs 200 ms for 3,000 users. Design it.**
*Strong answer:* "First: are they aggregations or key lookups? For selective analytics, Lakehouse//RT is designed for this, but it is in Public Preview, so I check support requirements. For lookups with writes, Lakebase with synced tables. I would precompute with materialized views and cache at the application. Then a load test with realistic concurrency."
*Follow-up:* "And if preview is not allowed?" Synced tables in Lakebase, or a serverless warehouse with precomputed results and an application cache, with an honest latency target.
*Weak answer:* "A bigger warehouse."

## Recap

- Scale up for spill, out for queues, and fix the query before both.
- Metric views calculate at the right grain; averages of averages lie.
- Embedded credentials bypass per-user rules.
- Genie is as good as its curated context.
- Know the serving ladder: warehouse, materialized view, Lakehouse//RT, Lakebase.

**Sources:** [Warehouse behaviour](https://learn.microsoft.com/en-us/azure/databricks/compute/sql-warehouse/warehouse-behavior), [Warehouse types](https://learn.microsoft.com/en-us/azure/databricks/compute/sql-warehouse/warehouse-types), [Lakehouse//RT](https://learn.microsoft.com/en-us/azure/databricks/compute/sql-warehouse/real-time), [Metric views](https://learn.microsoft.com/en-us/azure/databricks/metric-views/), [Genie](https://learn.microsoft.com/en-us/azure/databricks/genie/), [Power BI](https://learn.microsoft.com/en-us/azure/databricks/partners/bi/power-bi)
