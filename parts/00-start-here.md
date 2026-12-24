# Part 0: Start here

## How this document works

This is a 30-day path for an experienced software developer who wants to clear interviews for senior data engineering roles and hold a credible conversation about the whole Azure Databricks platform. It assumes you can code. It does not assume you know Spark, Delta Lake or Databricks.

| Part | Content | When you use it |
|---|---|---|
| 0 | Setup, calendar, sample data, self-assessment | Before Day 1 |
| 1 | 30 daily lessons with examples, labs, questions and answers | One per day |
| 2 | Capstone project | Days 7, 14, 22 and 28 |
| 3 | 150-question interview bank, 8 system designs, 12 behavioural questions | Days 21 to 30, and as revision |
| 4 | 60 SQL problems | Two per day from Day 1 |
| 5 | Object-oriented Python lesson and 60 Python problems | Two per day from Day 1 |
| 6 | Cheat sheets, glossary, name changes, last-24-hours sheet | Ongoing |
| 7 | Field scenarios: 10 production incidents, 9 tuning cases, 4 data migrations, 3 code migrations, 8 architecture decisions | Days 21 to 30, with a practice plan at the end of the part |

Three conventions matter:

- **Code marked "Tested"** was run while this document was being written, on open source Apache Spark 4.3 in local mode, DuckDB or plain Python 3.13. Output shown under it comes from that run. All other code needs a Databricks workspace or an Azure subscription and is marked **"Not executed here"**. Read it against the linked documentation before relying on it.
- **Feature status** (GA, Public Preview, Beta) was checked against Azure Databricks documentation in December 2026. Status changes monthly, so confirm it before you quote it in an interview.
- **UNVERIFIED** marks anything that could not be confirmed from documentation.

> Names change often on this platform, and interviewers use old names for years. Part 6 has a full old-to-new table. The five you need today: Delta Live Tables is now Lakeflow pipelines (Spark Declarative Pipelines), Workflows is Lakeflow Jobs, Databricks Asset Bundles is Declarative Automation Bundles, Delta Sharing is OpenSharing, and Vector Search is AI Search.

## What a 60 LPA interview is testing

No public source describes a standard interview loop for this salary band, so treat this section as informed judgement. At senior level the technical questions are a filter, and the offer is decided by three other things:

1. **Depth on demand.** You say "I used liquid clustering", and the interviewer asks why, then what happens at write time, then when it is the wrong choice. Shallow knowledge fails at the second question. Every lesson here goes at least three questions deep.
2. **Trade-offs with numbers.** "It depends" is an incomplete answer. "It depends on latency; at a 15-minute requirement I would run a triggered pipeline, because an always-on cluster costs roughly 24 hours of compute a day for about two hours of work" is a senior answer.
3. **Ownership.** Incidents you handled, decisions you defended, costs you reduced, people you unblocked. Day 28 covers this. Start a notes file today and write down one real story from your career each week.

## 30-day calendar

Start on a Monday. Weekdays are planned at 3 hours and weekend days at 6 hours, which totals 114 hours.

| Day | Topic | Hours | SQL drills | Python drills |
|---|---|---|---|---|
| 1 Mon | Lakehouse and Azure Databricks architecture | 3 | 1–2 | 1–2 |
| 2 Tue | Compute, runtimes, Photon, cost, developer tools | 3 | 3–4 | 3–4 |
| 3 Wed | Spark internals | 3 | 5–6 | 5–6 |
| 4 Thu | PySpark and Spark SQL in depth | 3 | 7–8 | 7–8 |
| 5 Fri | Delta Lake internals | 3 | 9–10 | 9–10 |
| 6 Sat | Performance engineering | 6 | 11–12 | 11–12 |
| 7 Sun | Review, mock 1, capstone milestone 1 | 6 | 13–14 | 13–14 |
| 8 Mon | Ingestion: ADLS, Auto Loader, ADF, VARIANT | 3 | 15–16 | 15–16 |
| 9 Tue | Structured Streaming foundations | 3 | 17–18 | 17–18 |
| 10 Wed | Stateful streaming and exactly-once | 3 | 19–20 | 19–20 |
| 11 Thu | Lakeflow pipelines | 3 | 21–22 | 21–22 |
| 12 Fri | CDC, SCD and Lakeflow Connect | 3 | 23–24 | 23–24 |
| 13 Sat | Lakeflow Jobs and data modelling | 6 | 25–26 | 25–26 |
| 14 Sun | Review, mock 2, capstone milestone 2 | 6 | 27–28 | 27–28 |
| 15 Mon | Unity Catalog | 3 | 29–30 | 29–30 |
| 16 Tue | Fine-grained governance and privacy | 3 | 31–32 | 31–32 |
| 17 Wed | Azure security and networking | 3 | 33–34 | 33–34 |
| 18 Thu | Sharing, clean rooms, federation | 3 | 35–36 | 35–36 |
| 19 Fri | Databricks SQL and BI | 3 | 37–38 | 37–38 |
| 20 Sat | Machine learning platform | 6 | 39–40 | 39–40 |
| 21 Sun | Generative AI and agents | 6 | 41–42 | 41–42 |
| 22 Mon | Lakebase, Apps, mock 3, capstone milestone 3 | 3 | 43–44 | 43–44 |
| 23 Tue | CI/CD, bundles and testing | 3 | 45–46 | 45–46 |
| 24 Wed | Observability and FinOps | 3 | 47–48 | 47–48 |
| 25 Thu | Reliability, migration, troubleshooting | 3 | 49–50 | 49–50 |
| 26 Fri | System design: method, batch and CDC | 3 | 51–52 | 51–52 |
| 27 Sat | System design: streaming, multi-tenant, AI | 6 | 53–54 | 53–54 |
| 28 Sun | Leadership rounds, resume, negotiation | 6 | 55–56 | 55–56 |
| 29 Mon | Full mock loop | 3 | 57–58 | 57–58 |
| 30 Tue | Gap closing and final revision | 3 | 59–60 | 59–60 |

**Weekday plan (3 hours):** 75 minutes on the lesson, 45 minutes on the example and lab, 45 minutes on the four drills, 15 minutes answering the interview questions aloud. Speaking the answers matters more than reading them again.

**Weekend plan (6 hours):** two 3-hour blocks. Use the first for the lesson and lab, and the second for the capstone, drills and a timed mock.

**If you fall behind:** cut labs before lessons, and lessons 20 to 22 before lessons 3 to 6. Never cut Days 3, 5, 6, 10, 15, 26 or 27. Those carry most senior interviews.

## Self-assessment

Answer aloud, one minute each, before Day 1. Score 0 (cannot answer), 1 (partial) or 2 (confident). Repeat on Day 30.

| # | Question | Lesson |
|---|---|---|
| 1 | What happens between calling `df.count()` and seeing a number? | 3 |
| 2 | Why does one task in a stage take 40 minutes when the others take 20 seconds? | 6 |
| 3 | How does Delta Lake give ACID guarantees on object storage? | 5 |
| 4 | What does a watermark do, and what does it not do? | 10 |
| 5 | When is a materialized view a better choice than a streaming table? | 11 |
| 6 | How do you handle an update that arrives before its insert? | 12 |
| 7 | What does a user need in order to read one table in Unity Catalog? | 15 |
| 8 | How do you prove a customer's data is physically deleted? | 16 |
| 9 | How does a serverless job reach a storage account behind a firewall? | 17 |
| 10 | How do you find which job caused last month's cost increase? | 24 |
| 11 | How would you size a pipeline for 500 million events a day? | 26 |
| 12 | Tell me about a technical decision you got wrong. | 28 |

A score under 8 is normal at the start. By Day 30, aim for 20 or more.

## Environment setup

### Option A: Databricks Free Edition (use this for most labs)

Free Edition costs nothing and gives you serverless notebooks, one 2X-Small SQL warehouse, up to 5 concurrent job tasks, one active pipeline per pipeline type, and Unity Catalog. According to the documentation it does **not** support R or Scala, custom workspace storage locations, clean rooms, Lakeflow Connect CDC connectors, private networking, SSO or SCIM, or account-level APIs. It is for non-commercial use only. If you exceed the quota, compute stops for the rest of the day.

1. Sign up for Databricks Free Edition with an email address, Google or Microsoft account.
2. Open a SQL editor and create your practice schemas:

*SQL · Not executed here*

```sql
-- If CREATE CATALOG is not permitted in your workspace, use the catalog that already exists there
-- and replace kirana_dev with its name everywhere in this document.
CREATE CATALOG IF NOT EXISTS kirana_dev;
CREATE SCHEMA IF NOT EXISTS kirana_dev.bronze;
CREATE SCHEMA IF NOT EXISTS kirana_dev.silver;
CREATE SCHEMA IF NOT EXISTS kirana_dev.gold;
CREATE SCHEMA IF NOT EXISTS kirana_dev.practice;
CREATE VOLUME IF NOT EXISTS kirana_dev.bronze.landing;
```

3. Install the Databricks CLI on your computer and authenticate with OAuth:

*Command line · Not executed here*

```bash
databricks auth login --host https://<your-workspace-url>
databricks current-user me
```

### Option B: Azure subscription (Days 1, 8, 9, 17, 23)

You need this for ADLS Gen2, access connectors, Event Hubs, Key Vault and networking. New workspaces are Premium tier only: from 1 April 2026 Standard could no longer be selected, and from 1 October 2026 remaining Standard workspaces are being upgraded automatically.

**Cost controls to set before creating anything:**

1. Create one resource group, `rg-databricks-learning`, and put every resource in it.
2. Create an Azure budget with email alerts at 50%, 80% and 100%. A budget sends alerts. It does not stop spending.
3. On every cluster, set auto-termination to 15 minutes and use a single-node cluster.
4. NAT gateways, private endpoints, Event Hubs namespaces and Lakeflow Connect gateways bill while idle. Delete them the same day.
5. **Teardown:** delete the resource group when the lab ends, then confirm in Cost Management two days later that charges stopped.

*Command line · Not executed here*

```bash
az group delete --name rg-databricks-learning --yes
```

### Option C: Local Spark (offline practice)

`pip install pyspark` with Java 17 or 21 runs every "Tested" block in this document. On Windows, in-memory work succeeds without extra setup. Writing files, including Delta tables, needs Hadoop native binaries, so use Free Edition for those.

## The running example: KiranaKart

KiranaKart is a fictional Indian quick-commerce company. It takes grocery orders on a phone app and delivers them from neighbourhood stores in 10 to 30 minutes. Every lesson, drill and system design uses it, so you learn the schema once.

```text
customers ----< orders >---- stores ----< riders (manager_id -> riders)
                  |                          |
                  |                          +---- orders.rider_id
                  +----< order_items >---- products
                  +----< payments
stores x products ----< inventory (daily snapshot)
customers ----< app_events (JSON payload)
customers ----< customer_changes (CDC feed)
```

| Table | Grain (one row per) | Columns |
|---|---|---|
| customers | customer | customer_id, name, email, city, signup_date, referred_by |
| products | product | product_id, name, category, brand, unit_price |
| stores | store | store_id, city, zone, opened_on |
| riders | rider | rider_id, name, store_id, manager_id, joined_on |
| orders | order | order_id, customer_id, store_id, rider_id, order_ts, delivered_ts, status, total_amount |
| order_items | order and product | order_id, product_id, quantity, unit_price |
| payments | payment attempt | payment_id, order_id, method, status, amount, paid_ts |
| inventory | store, product and day | store_id, product_id, snapshot_date, qty_on_hand |
| app_events | app event | event_id, customer_id, event_ts, event_type, payload |
| customer_changes | change event | customer_id, city, op, change_ts, seq |

The file `code/setup_kirana.sql` creates all ten as temporary views with small, hand-made data. It contains deliberate problems: a duplicate email, a missing email, a duplicate payment, an order total that does not match its items, a duplicated event, a missing inventory day and out-of-order CDC rows. The drills ask you to find them.

> Money is stored as `DECIMAL(10,2)`, never `DOUBLE`. Binary floating point cannot represent 0.10 exactly, and finance teams notice when totals drift.

### Volume generator

The small data teaches logic. Performance labs need volume and skew. This generator builds any number of orders in parallel, with 20% of them assigned to one store to create realistic skew.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F

def make_orders(spark, n_orders: int, hot_share: float = 0.20, partitions: int = 8):
    """Deterministic synthetic orders. Store 1 receives hot_share of all rows, plus its normal share."""
    base = spark.range(0, n_orders, 1, partitions).withColumnRenamed("id", "order_id")
    h = lambda salt, mod: F.pmod(F.xxhash64("order_id", F.lit(salt)), F.lit(mod))
    return (base
        .withColumn("customer_id", h("cust", 500_000) + 1)
        .withColumn("store_id", F.when(h("hot", 1000) < int(hot_share * 1000), F.lit(1))
                                 .otherwise(h("store", 400) + 1))
        .withColumn("order_ts", F.lit("2026-10-01").cast("timestamp")
                                 + F.make_dt_interval(secs=h("ts", 60 * 86400)))
        .withColumn("status", F.when(h("st", 100) < 4, "CANCELLED").otherwise("DELIVERED"))
        .withColumn("total_amount", (F.lit(50) + h("amt", 95000) / 100).cast("decimal(10,2)")))

df = make_orders(spark, 200_000)
df.groupBy("store_id").count().orderBy(F.desc("count")).show(3)
assert df.count() == 200_000
assert df.where("store_id = 1").count() > 39_000
```

**Output (from an actual run)**

```text
+--------+-----+
|store_id|count|
+--------+-----+
|       1|40475|
|      83|  451|
|     151|  445|
+--------+-----+
only showing top 3 rows
```

To persist it on Databricks:

*Python · Not executed here*

```python
make_orders(spark, 50_000_000, partitions=200).write.mode("overwrite").saveAsTable("kirana_dev.practice.orders_big")
```

Start with 5 million rows on Free Edition, because its compute size is limited. Hashing the row ID instead of calling `rand()` makes the data repeatable, so a performance comparison between two runs uses identical input.

## Exam objective tracker

The syllabus covers all nine sections of the Databricks Certified Data Engineer Professional guide dated 9 October 2026 (60 scored questions, 120 minutes) and the four groups in Microsoft's DP-750 study guide. Certification is optional for the interviews, but the objectives are a good completeness check.

| Professional exam section | Weight | Lessons |
|---|---|---|
| 1. Developing code with Python and SQL | 23% | 4, 9, 10, 11, 12, 13, 23 |
| 2. Data ingestion and acquisition | 12% | 8, 9, 12, 18 |
| 3. Data manipulation | 12% | 4, 8, 11, 21 |
| 4. Monitoring and alerting | 10% | 11, 13, 19, 24 |
| 5. Cost and performance optimization | 15% | 5, 6, 19, 24 |
| 6. Data security and compliance | 8% | 15, 16, 17 |
| 7. Data governance | 5% | 15, 16 |
| 8. Debugging and deploying | 10% | 6, 13, 23, 25 |
| 9. Data modelling | 5% | 6, 13, 19 |

| DP-750 skill group | Weight | Lessons |
|---|---|---|
| Set up and configure an Azure Databricks environment | 15–20% | 1, 2, 15 |
| Secure and govern Unity Catalog objects | 15–20% | 15, 16, 17, 18 |
| Prepare and process data | 30–35% | 4, 5, 8, 9, 11, 12, 13 |
| Deploy and maintain data pipelines and workloads | 30–35% | 6, 13, 23, 24, 25 |

**Sources:** [Free Edition limitations](https://learn.microsoft.com/en-us/azure/databricks/getting-started/free-edition-limitations), [Standard tier end of life](https://learn.microsoft.com/en-us/azure/databricks/admin/account-settings/standard-tier), [Professional exam guide](https://www.databricks.com/sites/default/files/2026-10/Databricks-Certified-Data-Engineer-Professional-Exam-Guide-9-Oct-2026.pdf), [DP-750 study guide](https://learn.microsoft.com/en-us/credentials/certifications/resources/study-guides/dp-750)
