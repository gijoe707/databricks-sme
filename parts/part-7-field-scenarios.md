# Part 7: Field scenarios

The question bank in Part 3 trains short answers. This part trains the longer conversation: "Here is a situation. Talk me through it." It contains ten production incidents, nine performance cases, four data migrations, three code migrations from legacy tools and eight architecture decisions.

**How to use it.** Read the situation and the evidence, then stop. Say aloud what you would check first and what you suspect. Only then read on. Two scenarios per day from Day 21 to Day 30 is a good pace.

**What is real here.** The companies, log extracts and volumes are constructed for teaching. The mechanisms, error classes and product behaviour are real. Where a scenario needs a throughput or a price, the number is marked as an assumption. Everything labelled "Tested" was run locally, and its output is shown.

| If the interviewer says | Practise |
|---|---|
| "Tell me about a production issue you handled" | A1 to A10 |
| "This job is slow. What do you do?" | B1 to B9 |
| "We are moving from X to Databricks" | C1 to C4 |
| "We have 800 stored procedures" or "We run Informatica" | D1 to D3 |
| "Why did you choose this architecture?" | E1 to E8 |

> **Do not present these as your own experience.** Use them to learn the reasoning, then attach the same structure to incidents you have really handled. Interviewers at this level ask for the third and fourth detail, and invented stories fail there.

## A. Live production incidents

Each incident follows the same order, because the order is what interviewers assess: evidence, first moves, diagnosis, cause, repair, prevention. Day 25 has the general method for leading an incident.

### A1. The stream that restarted cleanly and lost seven and a half hours

**Situation.** On Saturday at 02:10 the stream `orders_ingest` stops because its service principal lost access to Event Hubs. Nobody is on call for it. On Monday at 09:30 an engineer restores the access and restarts the stream. It fails at once with a message that offsets are no longer available. The engineer finds a forum answer, sets `failOnDataLoss` to `false`, and the stream turns green. On Tuesday, finance reports that Saturday's revenue is far too low.

**Evidence.**

```text
Mon 09:32  ERROR  Partition 3: offset 88,120,441 requested, earliest available 90,377,102
Mon 09:41  config change: failOnDataLoss true -> false
Mon 09:42  stream RUNNING, catching up
Event Hubs: retention = 2 days, 8 partitions, Capture = enabled (container: ehcapture)
```

**First moves.**

1. Say that the gap is confirmed, and give its limits. (All times are in UTC.) Finance needs to know which hours are wrong, not why.
2. Mark Saturday in the revenue dashboard as incomplete.
3. Do **not** restart the stream with a new checkpoint. It is working correctly on current data.

**Diagnosis.** Event Hubs keeps events for a configured time, here two days. The stream was down for more than 55 hours. Events older than 48 hours at the moment of restart had expired. `failOnDataLoss = true` stopped the stream because exactly this had happened. The change did not repair anything. It switched off the alarm.

The size of the gap must be measured, not estimated. This is possible because the bronze table stores the partition and the offset of each event, which is a habit from Day 9. Inside one partition, a jump in the offsets marks the lost interval:

*SQL · Tested on local Spark*

```sql
WITH bronze AS (
  SELECT * FROM VALUES
    (3, 100, TIMESTAMP '2026-12-05 02:07:10'), (3, 101, TIMESTAMP '2026-12-05 02:08:55'),
    (3, 102, TIMESTAMP '2026-12-05 02:09:58'), (3, 611, TIMESTAMP '2026-12-05 09:42:31'),
    (3, 612, TIMESTAMP '2026-12-05 09:43:20'), (4, 700, TIMESTAMP '2026-12-05 02:09:40'),
    (4, 701, TIMESTAMP '2026-12-05 02:10:02'), (4, 990, TIMESTAMP '2026-12-05 09:42:15')
  AS t(kafka_partition, kafka_offset, event_ts)),
steps AS (
  SELECT *, LAG(kafka_offset) OVER w AS prev_offset, LAG(event_ts) OVER w AS prev_ts
  FROM bronze WINDOW w AS (PARTITION BY kafka_partition ORDER BY kafka_offset))
SELECT kafka_partition, prev_offset + 1 AS first_missing, kafka_offset - 1 AS last_missing,
       kafka_offset - prev_offset - 1 AS missing_events, prev_ts AS gap_from, event_ts AS gap_to
FROM steps WHERE kafka_offset > prev_offset + 1
ORDER BY kafka_partition;
```

**Output (from an actual run)**

| kafka_partition | first_missing | last_missing | missing_events | gap_from | gap_to |
|---|---|---|---|---|---|
| 3 | 103 | 610 | 508 | 2026-12-05 02:09:58 | 2026-12-05 09:42:31 |
| 4 | 702 | 989 | 288 | 2026-12-05 02:10:02 | 2026-12-05 09:42:15 |

In this small sample, the gap runs from 02:10 to 09:42 on Saturday in both partitions. That fits the theory: the stream resumed on Monday at 09:42, and events older than 48 hours were gone. The estimate and the measurement agree, so there is no second problem. One warning: topics with log compaction or transactional producers have natural holes in their offsets. There, compare counts per hour with the producer instead.

**Root cause.** Three weaknesses met. Retention was shorter than a weekend. The stream had no lag alert. A safety setting was changed without understanding what it reported.

**Repair.** Event Hubs Capture writes every event to storage as Avro, with the original content in the `Body` column. That is a second copy of the lost hours.

*Python · Not executed here*

```python
from pyspark.sql import functions as F

capture = (spark.read.format("avro")
    .load("abfss://ehcapture@kiranaraw.dfs.core.windows.net/kirana-ns/orders/*/2026/12/05/*/*/*.avro")
    .select(F.col("Body").cast("string").alias("body"), "EnqueuedTimeUtc", "SequenceNumber"))

lost = (capture
    .withColumn("e", F.from_json("body", "event_id STRING, order_id BIGINT, status STRING, amount DECIMAL(10,2), event_ts TIMESTAMP"))
    .select("e.*", F.lit("capture_backfill_2026_12_08").alias("_source")))

lost.createOrReplaceTempView("lost")
spark.sql("""
  MERGE INTO kirana_prod.bronze.order_events t
  USING (SELECT * FROM lost QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts) = 1) s
  ON t.event_id = s.event_id
  WHEN NOT MATCHED THEN INSERT (event_id, order_id, status, amount, event_ts, _source)
                        VALUES (s.event_id, s.order_id, s.status, s.amount, s.event_ts, s._source)
""")
```

Three decisions are hidden in this code. It loads the whole day and lets the merge ignore what already exists, because an exact time filter would risk a second gap at the edges. It matches on the business key `event_id`, not on offsets, because the two copies need not number events in the same way. It writes a `_source` value, so that the repaired rows can be found and removed.

Then silver and gold need the affected dates recalculated. If silver has stateful logic with a watermark, late rows from bronze are dropped there. Rebuild those dates with a batch job.

**Without Capture**, the options are worse, in this order: replay from the producer's database, which still has the orders; accept the loss and document it. Say this in the interview. It shows why the second copy was worth paying for.

**Prevention.**

- Retention longer than the longest realistic outage. Event Hubs allows up to 7 days in the Standard tier and 90 days in Premium and Dedicated.
- An alert when the age of the newest event in bronze exceeds 15 minutes, with a person on duty.
- A second alert at half the retention time. At that point an outage becomes a data loss.
- `failOnDataLoss` changes need a review by a second person.

**Tell it in an interview.** "The restart was green, and that was the real problem. I measured the gap from the offsets in bronze, filled it from Event Hubs Capture with an insert-only merge on the event ID, and recalculated the two affected days. Then I raised the retention and put an alert at half of it, because that is the last moment when an outage is still only an outage."

### A2. Someone deleted the checkpoint

**Situation.** A developer adds a column to the deduplication key of a streaming query. The stream refuses to start, because its state has another schema. To "clean up", the developer deletes the checkpoint folder and starts again. The source topic keeps 40 days. Within twenty minutes, customers receive SMS messages about deliveries from November, and the silver table grows by almost 500 million rows.

**Evidence.**

```text
11:02  bundle deploy, job order_notifications
11:04  FAILED: state schema of the restarted query is not compatible
11:09  /Volumes/kirana_prod/ops/checkpoints/order_notifications  deleted
11:10  RUNNING. inputRowsPerSecond: 410,000 (normal: 900)
11:31  Support: "customers get old delivery messages"
```

**First moves.** Stop the stream immediately. Messages cannot be recalled, and each minute sends more. Then stop the downstream jobs that read the table. Only after that, look at the data.

**Diagnosis.** The checkpoint is the only place that knows which offsets were processed. Without it, the query is a *new* query, and it starts where `startingOffsets` tells it to. Here this was `earliest`, a value left over from the first deployment. The option had been ignored for a year, because it applies only to new queries. So 40 days were read again.

The input rate is the clue. A normal restart catches up a few minutes. An input 450 times above normal means a replay.

**Two kinds of damage need two repairs.**

| Effect | Can it be undone? | Repair |
|---|---|---|
| Duplicate rows in silver | Yes | `RESTORE` if nothing else wrote to the table, otherwise delete duplicates by key |
| SMS messages sent | No | Inform support, apologise, and make sending idempotent |

For the table, first check who has written since 11:09:

*SQL · Not executed here*

```sql
DESCRIBE HISTORY kirana_prod.silver.order_status;            -- find the last version before 11:09, for example 8841
RESTORE TABLE kirana_prod.silver.order_status TO VERSION AS OF 8841;
```

If other jobs also wrote good rows, a restore would delete their work. Then remove only the copies. The rule is: per event, keep the row that was loaded first.

*SQL · Tested on local Spark*

```sql
WITH silver AS (
  SELECT * FROM VALUES
    ('e1', 1001, 'DELIVERED', TIMESTAMP '2026-11-20 08:00:00'), ('e1', 1001, 'DELIVERED', TIMESTAMP '2026-12-09 11:12:00'),
    ('e2', 1002, 'DELIVERED', TIMESTAMP '2026-11-20 08:00:05'), ('e2', 1002, 'DELIVERED', TIMESTAMP '2026-12-09 11:12:00'),
    ('e9', 1009, 'PLACED',    TIMESTAMP '2026-12-09 11:15:00')
  AS t(event_id, order_id, status, loaded_at)),
ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY loaded_at) AS rn FROM silver)
SELECT event_id, status, loaded_at, IF(rn = 1, 'keep', 'delete') AS action FROM ranked ORDER BY event_id, loaded_at;
```

**Output (from an actual run)**

| event_id | status | loaded_at | action |
|---|---|---|---|
| e1 | DELIVERED | 2026-11-20 08:00:00 | keep |
| e1 | DELIVERED | 2026-12-09 11:12:00 | delete |
| e2 | DELIVERED | 2026-11-20 08:00:05 | keep |
| e2 | DELIVERED | 2026-12-09 11:12:00 | delete |
| e9 | PLACED | 2026-12-09 11:15:00 | keep |

Event `e9` is new and must survive, although it was loaded during the incident. That is why "delete everything loaded after 11:09" is the wrong repair.

**Restart correctly.** Use a new checkpoint folder with a version in its name, and start slightly before the moment of the last good commit:

*Python · Not executed here*

```python
stream = (spark.readStream.format("kafka")
    .option("subscribe", "orders")
    .option("startingTimestamp", str(last_good_ms - 40 * 60 * 1000))   # 40 minutes of overlap
    .load())                                                          # connection options as in Day 9
# ... deduplication with the new key ...
#   .option("checkpointLocation", "/Volumes/kirana_prod/ops/checkpoints/order_notifications_v2")
```

The overlap is safe only if the sink is idempotent. The overlap must also cover the watermark: with a 30-minute watermark, start at least 30 minutes earlier, because the new state knows nothing about events before the start. Open windows have the same requirement.

**Make the messages idempotent.** Do not send from `foreachBatch` directly. Write a row to an *outbox* table with a unique `message_id` built from order and status. A separate sender picks unsent rows, ignores messages older than 30 minutes, and records the result. A replay then produces no new message.

**Prevention.**

- Developers have no delete right on the production checkpoint volume. Only the job's service principal writes there.
- `startingOffsets` in production is an explicit timestamp, never `earliest`.
- `maxOffsetsPerTrigger` limits how fast a mistake grows.
- The runbook contains a page, "Changing a stateful query": new checkpoint, start time, overlap, who decides.

**Follow-up: "The same thing happens in a Lakeflow pipeline. What is different?"** Pipelines manage checkpoints themselves, so nobody can delete a folder. For an incompatible change you reset the checkpoint of the affected flow and continue, or run a full refresh, which clears the table. *Rewind* (Beta in December 2026) returns tables, offsets and state together to an earlier point. It helps after a wrong transformation. It does not help with an incompatible state schema.

### A3. The rider who disappeared from the reports

**Situation.** The weekly report shows that 38% of deliveries have no rider. Riders are paid from this data on Friday. Every job has been green for nine days, and the row counts are normal.

**Evidence.** Row counts and freshness are fine, so look at the *content*. The share of nulls per day is the quickest test of a column:

*SQL · Tested on local Spark*

```sql
WITH bronze AS (
  SELECT * FROM VALUES
    (1, DATE '2026-12-01', 'app 5.8', '{"order_id":1,"rider_id":7}'),
    (2, DATE '2026-12-01', 'app 5.8', '{"order_id":2,"rider_id":4}'),
    (3, DATE '2026-12-02', 'app 5.9', '{"order_id":3,"riderId":4}'),
    (4, DATE '2026-12-02', 'app 5.8', '{"order_id":4,"rider_id":2}'),
    (5, DATE '2026-12-03', 'app 5.9', '{"order_id":5,"riderId":9}'),
    (6, DATE '2026-12-03', 'app 5.9', '{"order_id":6,"riderId":7}')
  AS t(id, d, app_version, body))
SELECT d, app_version, COUNT(*) AS n,
       COUNT_IF(get_json_object(body, '$.rider_id') IS NULL) AS rider_null,
       COUNT_IF(get_json_object(body, '$.riderId') IS NOT NULL) AS new_name_found
FROM bronze GROUP BY d, app_version ORDER BY d, app_version;
```

**Output (from an actual run)**

| d | app_version | n | rider_null | new_name_found |
|---|---|---|---|---|
| 2026-12-01 | app 5.8 | 2 | 0 | 0 |
| 2026-12-02 | app 5.8 | 1 | 0 | 0 |
| 2026-12-02 | app 5.9 | 1 | 1 | 1 |
| 2026-12-03 | app 5.9 | 2 | 2 | 2 |

**Diagnosis.** The nulls appear only for app version 5.9. A new field, `riderId`, appears in the same rows. The mobile team changed the naming style in one release. The share grows as customers update the app, which is why nobody saw a sudden break.

Why did nothing fail? The Auto Loader job passed a fixed schema and had a rescued data column. An unknown field is then stored in `_rescued_data`, and the expected column is null. That behaviour is correct and useful, because the data is not lost. The failure was that nobody watched the column. With the default evolution mode for a schema that Auto Loader infers, the stream would have stopped on the first unknown column and asked for attention.

**First moves.** Stop Friday's rider payment run, and tell operations why. Wrong payments are harder to reverse than late ones.

**Repair.** First correct the parsing for new data, then the history:

*SQL · Not executed here*

```sql
-- New data: accept both names while both app versions are in use
--   coalesce(rider_id, cast(_rescued_data:riderId AS INT)) AS rider_id
MERGE INTO kirana_prod.silver.deliveries t
USING (
  SELECT order_id, CAST(_rescued_data:riderId AS INT) AS rider_id
  FROM kirana_prod.bronze.deliveries_raw
  WHERE rider_id IS NULL AND _rescued_data:riderId IS NOT NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY event_ts DESC) = 1
) s
ON t.order_id = s.order_id AND t.rider_id IS NULL
WHEN MATCHED THEN UPDATE SET t.rider_id = s.rider_id;
```

The condition `t.rider_id IS NULL` protects rows that were corrected by hand in the meantime.

**Prevention.** Three layers, each catching a different case:

1. **Contract.** The event schema lives in a repository shared with the mobile team. Renaming a field fails their build.
2. **Expectation on content.** `rider_id IS NOT NULL` for status `DELIVERED`, with an alert above 2%, because a few nulls are normal.
3. **Watch the rescue column.** Alert when the share of rows with `_rescued_data IS NOT NULL` changes. This finds *every* future change of the schema, not only this one.

**Tell it in an interview.** "Green jobs told us the code ran. They did not tell us the data was right. I now treat a rescued data column without an alert as a silent failure."

### A4. The broadcast hint that grew up

**Situation.** A nightly margin job has run in 11 minutes for a year. Since Tuesday it fails after 25 minutes, sometimes with an out-of-memory error on the driver and sometimes with a broadcast timeout. A colleague doubled the driver's memory. It worked on Wednesday and failed again on Thursday.

**Evidence.**

```text
Job code (18 months old):
  sales.join(F.broadcast(price_by_store), ["store_id", "product_id"])

price_by_store     rows          size in memory (Spark UI, BroadcastExchange)
  last year        380,000       28 MB
  Monday           410,000       31 MB
  Tuesday          9,840,000     740 MB       <- prices are now set per store AND delivery hour
```

**Diagnosis.** The driver collects a broadcast table, builds a hash table and sends it to each executor. At 31 MB this is a good choice. At 740 MB it costs memory on the driver and again on every executor.

Without the hint, Spark would have noticed. The hint overrides the size check. This can be tested: even with automatic broadcasting switched off, the hint still wins.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
import re

spark.conf.set("spark.sql.adaptive.enabled", "false")              # show the static plan
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")       # automatic broadcast is off
sales = spark.range(100_000).withColumn("store_id", F.col("id") % 400)
price = spark.range(50_000).select((F.col("id") % 400).alias("store_id"), F.col("id").alias("price"))

def strategy(df):
    plan = df._jdf.queryExecution().executedPlan().toString()
    return re.search(r"(BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin)", plan).group(1)

print("with hint:   ", strategy(sales.join(F.broadcast(price), "store_id")))
print("without hint:", strategy(sales.join(price, "store_id")))
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
spark.conf.set("spark.sql.adaptive.enabled", "true")
```

**Output (from an actual run)**

```text
with hint:    BroadcastHashJoin
without hint: SortMergeJoin
```

**Second finding.** The new grain also breaks the result. The join uses store and product, but the price table now has 24 rows per store and product, one per hour. If the driver had survived, revenue would have been multiplied. The memory error was the lucky outcome.

**Repair.** Correct the join first, then the hint:

*Python · Not executed here*

```python
priced = (sales
    .withColumn("price_hour", F.hour(F.from_utc_timestamp("order_ts", "Asia/Kolkata")))
    .join(price_by_store, ["store_id", "product_id", "price_hour"], "left"))      # no hint: let AQE decide
```

After an adaptive shuffle join, the job takes 14 minutes. That is three minutes slower than the old broadcast, and it does not fail when the table grows again.

**Why more driver memory was the wrong repair.** It moved the limit without asking why the input had grown 24-fold overnight. When a stable job breaks, compare input sizes before configuration.

**Prevention.**

- No broadcast hint without a comment that states the expected size, and a check that stops the job when it is exceeded.
- A uniqueness test on the join key of every lookup table. This one test would have found both problems.
- Row count per input stored with each run, with an alert on a change by a factor of three.

### A5. Sixty jobs fail at four minutes past midnight

**Situation.** At 00:04, 60 jobs fail within two minutes. They belong to five teams. Jobs that only read managed tables continue to run.

**Evidence.**

```text
00:04:11  ingest_payments   AADSTS7000222: The provided client secret keys for app '9f1c...' are expired
00:04:13  ingest_refunds    AADSTS7000222: ...
00:04:40  export_partner_b  AADSTS7000222: ...
```

**Diagnosis.** Many teams at the same moment means a shared dependency. The code `AADSTS7000222` comes from Microsoft Entra ID, before any request reaches the storage account. Learn to separate three classes, because each has a different owner:

| Symptom | Meaning | Look at |
|---|---|---|
| Error with an `AADSTS` code, or HTTP 401 | "I do not know who you are" | Secret, certificate, tenant, clock |
| HTTP 403 with an authorisation message | "I know you, and you may not" | Role assignment, Unity Catalog grant, storage firewall |
| Timeout, or name not resolved | "I cannot reach you" | DNS, private endpoint, route |

**Root cause.** One app registration, created two years ago with a two-year secret, was used by 60 jobs. The person who created it had left. The expiry was visible in Entra ID all the time, and nobody looked.

**Repair, in the right order.**

1. Create a *second* secret for the same app. Entra ID allows several at once, so nothing else changes.
2. Store it as a new version of the same Key Vault secret. The jobs read it by name.
3. Test with one small job, not with 60.
4. Repair the failed runs in the order of dependencies: ingestion first, then silver. `databricks jobs repair-run` runs only the failed tasks.
5. Check the 00:00 to 01:00 window in the targets. Were time-based filters such as "last hour" shifted by the late run?

**Prevention: remove the secret.** Rotation reminders fail when people leave. Better designs have no secret that can expire:

- Storage access through an **access connector** with a managed identity and a Unity Catalog storage credential.
- Event Hubs, Key Vault and other Azure services through a **service credential** with a managed identity.
- CI/CD through **workload identity federation**, where Azure DevOps or GitHub exchanges its own short-lived token.
- For the few remaining secrets: an owner that is a team, a weekly report of secrets that expire within 45 days, and one identity per system, not one for 60 jobs.

**Follow-up: "Was it a good idea to use one identity for 60 jobs?"** No. It enlarged the failure, and it hides who reads what in the audit log. But one identity per job creates 60 objects to manage. A reasonable middle is one per source system and environment.
### A6. Revenue is three percent too high, and only in the past

**Situation.** The finance team compares October's revenue per city with the accounts. The warehouse shows 3% more. The total *without* the city is correct. The numbers for the current week are correct as well.

**Evidence.** The total is right, and the total by city is wrong. Between the two queries there is one join, to the customer history (`dim_customer`, SCD type 2). A join that adds rows points to more than one match per order. In an SCD type 2 table, each moment must belong to exactly one version. Test this rule directly:

*SQL · Tested on local Spark*

```sql
WITH dim_customer AS (
  SELECT * FROM VALUES
    (1, 'Bengaluru', DATE '2026-06-03', DATE '2026-10-05'),
    (1, 'Mumbai',    DATE '2026-10-05', CAST(NULL AS DATE)),
    (2, 'Mumbai',    DATE '2026-06-10', DATE '2026-10-20'),
    (2, 'Pune',      DATE '2026-10-08', CAST(NULL AS DATE))
  AS t(customer_id, city, valid_from, valid_to))
SELECT a.customer_id, a.city AS city_a, b.city AS city_b, b.valid_from AS overlap_from,
       LEAST(COALESCE(a.valid_to, DATE '9999-12-31'), COALESCE(b.valid_to, DATE '9999-12-31')) AS overlap_to
FROM dim_customer a JOIN dim_customer b
  ON a.customer_id = b.customer_id AND a.valid_from < b.valid_from
 AND b.valid_from < COALESCE(a.valid_to, DATE '9999-12-31')
ORDER BY 1;
```

**Output (from an actual run)**

| customer_id | city_a | city_b | overlap_from | overlap_to |
|---|---|---|---|---|
| 2 | Mumbai | Pune | 2026-10-08 | 2026-10-20 |

Customer 1 is correct: one version ends exactly where the next begins. Customer 2 has two valid cities from 8 to 20 October. Each order in this time counts twice.

**Root cause.** The history table was maintained by hand-written `MERGE` code. It closed the old version with the *processing date* (20 October) and opened the new one with the *event date* (8 October). For changes that arrive on the same day, both dates are equal, so tests passed. On 20 October a delayed file brought changes from 8 October.

**Repair.** The start dates are correct. The end date is a consequence of them, so recalculate it and do not patch single rows:

*SQL · Tested on local Spark*

```sql
WITH dim_customer AS (
  SELECT * FROM VALUES
    (2, 'Mumbai', DATE '2026-06-10', DATE '2026-10-20'), (2, 'Pune', DATE '2026-10-08', CAST(NULL AS DATE)),
    (1, 'Bengaluru', DATE '2026-06-03', DATE '2026-10-05'), (1, 'Mumbai', DATE '2026-10-05', CAST(NULL AS DATE))
  AS t(customer_id, city, valid_from, valid_to)),
orders AS (
  SELECT * FROM VALUES (1, 2, DATE '2026-10-12', 500), (2, 1, DATE '2026-10-12', 300), (3, 2, DATE '2026-10-01', 200)
  AS o(order_id, customer_id, order_date, amount)),
fixed AS (
  SELECT customer_id, city, valid_from,
         LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from) AS valid_to FROM dim_customer),
totals AS (
  SELECT 'before repair' AS state, SUM(o.amount) AS revenue, COUNT(*) AS joined_rows FROM orders o JOIN dim_customer d
    ON o.customer_id = d.customer_id AND o.order_date >= d.valid_from AND o.order_date < COALESCE(d.valid_to, DATE '9999-12-31')
  UNION ALL
  SELECT 'after repair', SUM(o.amount), COUNT(*) FROM orders o JOIN fixed d
    ON o.customer_id = d.customer_id AND o.order_date >= d.valid_from AND o.order_date < COALESCE(d.valid_to, DATE '9999-12-31')
  UNION ALL
  SELECT 'orders only', SUM(amount), COUNT(*) FROM orders)
SELECT * FROM totals;
```

**Output (from an actual run)**

| state | revenue | joined_rows |
|---|---|---|
| before repair | 1500 | 4 |
| after repair | 1000 | 3 |
| orders only | 1000 | 3 |

After the repair the joined revenue equals the revenue of the orders alone. This equality is also the best permanent test: **a join to a dimension must never change the sum of a fact.**

**Prevention.** Replace the hand-written code by `AUTO CDC` with `SEQUENCE BY` on the event time (Day 12). It handles late changes correctly. Run the overlap query as a daily check with an expected result of zero rows. Add the sum check to every gold table that joins a type 2 dimension.

**Tell it in an interview.** "The total was right and the breakdown was wrong, so the join was guilty before I opened any code. I proved it with one query on the table's own rule: one version per moment."

### A7. The weekend that cost as much as a month

**Situation.** On Monday, the budget alert for AI usage shows 26 times the normal weekend cost. No new project was started. Nobody has worked since Friday.

**Evidence.** Ask who, what and when, in one query:

*SQL · Not executed here*

```sql
SELECT usage_date, usage_metadata.job_id, billing_origin_product, sku_name, ROUND(SUM(usage_quantity), 1) AS dbus
FROM system.billing.usage
WHERE usage_date BETWEEN '2026-12-11' AND '2026-12-14'
GROUP BY ALL ORDER BY dbus DESC LIMIT 10;

SELECT DATE(period_start_time) AS d, task_key, result_state, COUNT(DISTINCT run_id) AS attempts
FROM system.lakeflow.job_task_run_timeline       -- one run_id per attempt of a task
WHERE job_id = '771204' AND period_start_time >= '2026-12-08'
GROUP BY ALL ORDER BY d;
```

```text
job 771204  review_sentiment    (one run per night, about 40,000 reviews)
task: classify_and_write        runs ai_query on all new reviews, then writes the result
result                          FAILED since Friday 22:10: column "label" does not exist
settings: max_retries = -1, min_retry_interval_millis = 0
attempts since Friday: 410
```

**Diagnosis.** On Friday evening, someone renamed a column in the target table. The write fails. Classification and write were combined in one retried unit, so each attempt classified all 40,000 reviews again and then failed at the last step. `max_retries = -1` means *retry without end*. A failing job became an expensive loop.

**Check the arithmetic before you name a cause:**

*Python · Tested*

```python
normal_runs, retried_runs, reviews = 2, 410, 40_000             # two normal nights in the weekend
cost_per_1000 = 0.9                                              # assumption, in any currency unit
normal = normal_runs * reviews / 1000 * cost_per_1000
actual = retried_runs * reviews / 1000 * cost_per_1000
print(f"normal weekend {normal:.0f}, this weekend at most {actual:.0f}, factor {actual / normal:.0f}")
print(f"attempts that explain a factor of 26: {26 * normal_runs}")
```

**Output (from an actual run)**

```text
normal weekend 72, this weekend at most 14760, factor 205
attempts that explain a factor of 26: 52
```

The numbers do not match. If all 410 attempts had classified everything, the factor would be 205, not 26. So only about 52 attempts were expensive. The run log shows the reason: after rate limits were reached, most attempts failed early. This matters. A cause that explains the direction but not the size is not yet the full explanation, and there might be a second problem.

**Repair.** Cancel the run and set `max_retries` to 2. Restore the column name, or adapt the write. Then run once.

**Prevention: three independent barriers.**

1. **Save expensive work before the step that can fail.** Classify into a staging table with the review ID as key, and process only reviews without a result. A retry then costs nothing:

*SQL · Not executed here*

```sql
INSERT INTO kirana_prod.silver.review_labels (review_id, label, model_version, labelled_at)
SELECT r.review_id, ai_query('review-classifier', r.review_text), 'v3', current_timestamp()
FROM kirana_prod.silver.reviews r
LEFT ANTI JOIN kirana_prod.silver.review_labels l ON r.review_id = l.review_id AND l.model_version = 'v3';
```

2. **Limit every loop.** Finite retries with a growing wait, a job timeout, and a rate limit on the model endpoint.
3. **Alert on speed, not only on totals.** A monthly budget alert reacts after the damage. "More than five attempts of the same task in one hour" reacts after an hour.

**Tell it in an interview.** "Retries are for temporary errors. A missing column is permanent. I separate the two, and I never put an expensive step and a fragile step in the same retry unit."

### A8. The report that disagreed with itself

**Situation.** Every morning between 06:00 and 06:10, the finance dashboard shows orders and payments that do not match. At 06:15 everything is correct. The finance director opens it at 06:05.

**Evidence.**

```text
05:58  gold.daily_orders      version 412 written
06:01  gold.daily_payments    version 398 written
06:09  gold.daily_refunds     version 377 written      <- net revenue uses all three
```

**Diagnosis.** There is no error to find. Each table is replaced atomically. The *set* of three tables is not. For eleven minutes the dashboard reads new orders with old refunds. Each part is consistent, and the whole is not.

**Options.**

| Option | How it works | Price |
|---|---|---|
| Transaction over several tables | All three writes become visible with one commit | Conditions on tables and compute, see below |
| Publish marker | Consumers read only batches that are marked as complete | Each consumer must use the view |
| One table | The three facts become one gold table | Works only if the grain is the same |
| Move the schedule | Finish at 05:30 | Hides the problem until the first late day |

**Repair with a transaction.** Azure Databricks supports transactions over several statements and tables. The conditions are strict: every table that is written must be a Unity Catalog **managed** table with **catalog commits** enabled. A non-interactive transaction runs on a SQL warehouse, on serverless compute, or on a cluster with Databricks Runtime 18.0 or higher.

*SQL · Not executed here*

```sql
ALTER TABLE kirana_prod.gold.daily_orders   SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported');
ALTER TABLE kirana_prod.gold.daily_payments SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported');
ALTER TABLE kirana_prod.gold.daily_refunds  SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported');

BEGIN ATOMIC
  DELETE FROM kirana_prod.gold.daily_orders   WHERE order_date = current_date() - 1;
  INSERT INTO kirana_prod.gold.daily_orders   SELECT * FROM kirana_prod.stage.daily_orders;
  DELETE FROM kirana_prod.gold.daily_payments WHERE order_date = current_date() - 1;
  INSERT INTO kirana_prod.gold.daily_payments SELECT * FROM kirana_prod.stage.daily_payments;
  DELETE FROM kirana_prod.gold.daily_refunds  WHERE order_date = current_date() - 1;
  INSERT INTO kirana_prod.gold.daily_refunds  SELECT * FROM kirana_prod.stage.daily_refunds;
END;
```

Calculate the heavy part before, into staging tables, and keep the transaction short. A long transaction has more time to conflict with other writers. Before you enable catalog commits, check that all readers support them: Databricks Runtime 16.4 or higher is required.

> Microsoft's page "Migrate your data warehouse to the Databricks lakehouse" still says that all transactions are table-level and that `BEGIN` and `END` do not exist. The newer Transactions page describes the feature above. In December 2026 the two pages contradict each other. If an interviewer quotes the old rule, explain both the rule and the conditions of the new feature.

**Repair without a transaction.** If some tables are external, use a publish marker. Each run writes its rows with a `batch_id`. The last task writes the ID to a control table. Views show only published batches:

*SQL · Tested on local Spark*

```sql
WITH orders_t AS (SELECT * FROM VALUES (411, 900), (412, 950) AS t(batch_id, orders)),
refunds_t AS (SELECT * FROM VALUES (411, 40) AS t(batch_id, refunds)),
publish_log AS (SELECT * FROM VALUES (411, 'complete') AS t(batch_id, state)),
current_batch AS (SELECT MAX(batch_id) AS b FROM publish_log WHERE state = 'complete')
SELECT 'latest of each table' AS reader, MAX_BY(o.orders, o.batch_id) AS orders,
       (SELECT MAX_BY(refunds, batch_id) FROM refunds_t) AS refunds, 'mixed batches 412 and 411' AS note FROM orders_t o
UNION ALL
SELECT 'published view', o.orders, r.refunds, CONCAT('batch ', c.b)
FROM current_batch c JOIN orders_t o ON o.batch_id = c.b JOIN refunds_t r ON r.batch_id = c.b;
```

**Output (from an actual run)**

| reader | orders | refunds | note |
|---|---|---|---|
| latest of each table | 950 | 40 | mixed batches 412 and 411 |
| published view | 900 | 40 | batch 411 |

**Tell it in an interview.** "Delta gave us atomic tables, and the business needed an atomic report. I named the unit that has to change together, and made that unit the commit."

### A9. One partition is forty minutes behind

**Situation.** During a cricket final, live order tracking is up to 40 minutes late for some stores and perfect for others. The cluster is only 30% busy. The team has already doubled the workers, without effect.

**Evidence.**

```text
partition     0      1      2      3      4      5      6      7
lag        1,204    980  1,377  1,102    899  1,240  1,015  2,310,455
```

**Diagnosis.** Average lag hides this. Seven partitions are current and one is far behind. More workers cannot help, because by default one partition is read by one Spark task. The producer uses `city` as the event key, and all events with the same key go to the same partition. Bengaluru, where the final is played, has a third of all orders.

The effect of the key can be calculated before anything is changed:

*Python · Tested*

```python
import hashlib
from collections import Counter

def partition_of(key, n=8):
    return int(hashlib.md5(str(key).encode()).hexdigest(), 16) % n

orders = []
for i in range(40_000):
    r = i % 100
    city = "Bengaluru" if r < 34 else "Mumbai" if r < 54 else "Delhi" if r < 70 else f"city_{r}"
    orders.append((i, city, i % 400))

for name, key in [("city", lambda o: o[1]), ("store_id", lambda o: f"s{o[2]}"), ("order_id", lambda o: o[0])]:
    share = Counter(partition_of(key(o)) for o in orders)
    print(f"key {name:9} busiest partition {max(share.values()) / len(orders):.0%}  (ideal {1/8:.0%})")
```

**Output (from an actual run)**

```text
key city      busiest partition 39%  (ideal 12%)
key store_id  busiest partition 16%  (ideal 12%)
key order_id  busiest partition 13%  (ideal 12%)
```

**Containment, in minutes.** Set `minPartitions` on the source to a multiple of the partitions, for example 64. Spark then divides a large offset range into several tasks, so the hot partition is read in parallel. This option costs some overhead for new consumers in each batch, and order inside the partition is no longer given by the task. If your logic uses a sequence number and not arrival order, this does no harm.

**Lasting repair.** Change the key to `order_id`. Which order guarantee is lost? Events of the *same order* still go to one partition, and that is what the status logic needs. Events of one city are no longer in sequence, and nothing depends on that. Always ask this question before you change a key.

**What not to do.** Adding partitions to the topic changes the mapping from key to partition. Old and new events of one order can then sit in different partitions, and may be processed in the wrong sequence. If you do it, do it together with a sequence number in each event.

**Prevention.** Monitor the *maximum* lag per partition and the ratio of maximum to median. Alert on a ratio above 10. Test the key with data from a peak day, not from an average day.

**Tell it in an interview.** "Doubling the cluster had no effect, and that was information: the limit was not compute. I looked at lag per partition instead of the average, and found one hot key."

### A10. A laptop overwrites production

**Situation.** At 17:40, the job `settle_payments` starts to use settlement rules that were replaced three weeks ago. 212 merchants receive wrong amounts. The Git repository contains the correct rules on `main`. The last pipeline deployment was two days ago and was correct.

**Evidence.** The code in Git is right and production is wrong, so ask who changed production:

*SQL · Not executed here*

```sql
SELECT event_time, user_identity.email, service_name, action_name, source_ip_address, user_agent
FROM system.access.audit
WHERE event_date = '2026-12-17' AND service_name = 'jobs'
  AND request_params['job_id'] = '88120'
ORDER BY event_time DESC;
```

```text
17:38:55  a developer's account   jobs   update/reset   user agent: databricks-cli, bundle deploy
```

**Diagnosis.** The developer wanted to deploy to the test environment from a feature branch that was three weeks old, and typed `-t prod`. The deployment worked, because developers had the right to change production jobs. This is not one person's mistake. A system in which one wrong word pays 212 merchants the wrong amount is a design fault.

**Repair.**

1. Pause the job, so that the 18:00 run does not repeat it.
2. Deploy the last good commit through the normal pipeline. Do not edit the job in the user interface. That would create a third state.
3. Find the affected payments by run ID, calculate the difference, and give finance a list. Correct with **new** booking entries. Financial records are not updated in place.
4. Compare *all* jobs of this bundle with Git, because the deployment replaced every resource in it.

**Prevention.**

*YAML · Not executed here*

```yaml
# databricks.yml, production target
targets:
  prod:
    mode: production
    git:
      branch: main              # deployment from another branch is refused unless --force is used
    run_as:
      service_principal_name: ${var.prod_sp}
    permissions:
      - level: CAN_VIEW
        group_name: data-developers
      - level: CAN_MANAGE
        service_principal_name: ${var.deploy_sp}
```

The branch check alone is not enough, because `--force` skips it. The real barrier is permission: only the service principal of the CI pipeline can deploy, and developers can view. Add an approval step for production in Azure DevOps or GitHub. For emergencies, keep a documented break-glass account that raises an alert when it is used.

**Follow-up: "How would you notice such a deployment in the future?"** With an alert on the audit log: any change to a production job by an identity other than the deployment principal. This finds manual changes in the user interface too.

**Tell it in an interview.** Leave out the developer's name and any blame. "The person made a normal mistake. My question was why the platform allowed it, and the answer was one missing permission boundary."
## B. Performance tuning cases

Day 6 has the method: find the slowest stage, name the cause, change one thing, measure again. These cases are the ones where the obvious remedy, a larger cluster, does not work.

Measurements marked "Tested" come from one laptop core and small data. Read them for the *ratio* and the shape of the plan, not for the seconds.

| Case | Signal | Remedy |
|---|---|---|
| B1 | One task has 40% of the rows, and its key is null | Treat null keys separately |
| B2 | `BroadcastNestedLoopJoin` on time ranges | Bin the range |
| B3 | A Python loop starts hundreds of jobs | One grouped job |
| B4 | A table joined with its own aggregate | Window function |
| B5 | The same table scanned 14 times | Conditional aggregation |
| B6 | `MERGE` reads the full target | Condition that prunes, checked for safety |
| B7 | Dashboards slow at 9:00, warehouse not busy at 9:30 | Fewer and smaller queries, then more clusters |
| B8 | Streaming latency far above the trigger interval | Remove fixed cost per batch |
| B9 | Nightly job recalculates three years | Recalculate only the affected dates |

### B1. The skew that salting does not explain

**Situation.** A job joins 2 billion app events with 20 million customers. One task runs for 50 minutes, and the others need 30 seconds. The team expects a customer with very many events. They find none: the largest has 9,000.

**Evidence.** Count the rows per key, *including null*:

*SQL · Not executed here*

```sql
SELECT customer_id, COUNT(*) AS n FROM kirana_prod.silver.app_events GROUP BY customer_id ORDER BY n DESC LIMIT 5;
-- NULL       812,440,118      <- visitors who are not logged in
-- 4471203          9,112
```

**Why it happens.** In a left join, rows with a null key find no partner, but they must be kept. Spark hashes the key to choose the partition, and all nulls have the same hash. So 40% of the table goes to one task, only to be passed through without a match.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F

spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.shuffle.partitions", "8")
events = (spark.range(0, 200_000, 1, 4)
          .withColumn("customer_id", F.when(F.col("id") % 10 < 4, F.lit(None)).otherwise(F.col("id") % 5000)))
customers = spark.range(0, 5000, 1, 2).select(F.col("id").alias("customer_id"), F.lit("x").alias("city"))

def rows_per_task(df):
    rows = df.withColumn("p", F.spark_partition_id()).groupBy("p").count().collect()
    return sorted((r["count"] for r in rows), reverse=True)

direct = events.join(customers, "customer_id", "left")
known = events.where("customer_id IS NOT NULL").join(customers, "customer_id", "left")
anonymous = events.where("customer_id IS NULL").withColumn("city", F.lit(None).cast("string"))
split = known.unionByName(anonymous)

print("direct:", rows_per_task(direct))
print("split: ", rows_per_task(split))
assert direct.count() == split.count() == 200_000
spark.conf.set("spark.sql.shuffle.partitions", "2")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
spark.conf.set("spark.sql.adaptive.enabled", "true")
```

**Output (from an actual run)**

```text
direct: [94360, 16280, 16000, 15920, 14840, 14680, 14240, 13680]
split:  [20000, 20000, 20000, 20000, 16280, 16000, 15920, 14840, 14680, 14360, 14240, 13680]
```

With the direct join, one of eight tasks has 94,360 rows: 80,000 nulls and its normal share. After the split, the eight join tasks are nearly equal. The four tasks with 20,000 rows are the anonymous events. They keep their original partitions and skip the shuffle completely, so the job also moves 40% less data.

**Will AQE do this for you?** Adaptive execution can split a skewed partition on the left side of a left join, so the task may become several tasks. It still shuffles 800 million rows that cannot match. The split removes the work. AQE only distributes it.

**The better question.** Does this result need visitors without a login at all? If the report counts *customers*, an inner join is the correct logic, and it filters null keys before the shuffle.

**Tell it in an interview.** "The team looked for a heavy customer. I included null in the count, and it was the heaviest key. We stopped shuffling rows that could never match."

### B2. Promotions by time range

**Situation.** Marketing wants to know which city-wide promotions were running when each order was placed. 60 million orders are compared with 20,000 promotions of a few hours each. There is no equal key, only `order_ts BETWEEN start AND end`. The query is stopped after three hours.

**Evidence.** The plan contains `BroadcastNestedLoopJoin`. Each order is compared with each promotion: 60 million times 20,000 is 1.2 trillion comparisons.

**Remedy.** Cut time into bins, and give both sides the bin as an equal key. A promotion that covers several bins is repeated once per bin. The exact condition stays in place, so the result does not change.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
import re

HOUR = 3600
orders = spark.range(0, 40_000, 1, 2).select(F.col("id").alias("order_id"), (F.col("id") * 60).alias("ts"))
promos = (spark.range(0, 4_000, 1, 2)
          .select(F.col("id").alias("promo_id"), (F.col("id") * 600).alias("s"), (F.col("id") * 600 + 2 * HOUR).alias("e")))

nested = orders.join(promos, (orders.ts >= promos.s) & (orders.ts < promos.e))

BIN = 2 * HOUR
o = orders.withColumn("bin", F.expr(f"ts div {BIN}"))
p = promos.withColumn("bin", F.explode(F.expr(f"sequence(s div {BIN}, (e - 1) div {BIN})")))
candidates = o.join(p, "bin")
binned = candidates.where("ts >= s AND ts < e")

op = lambda df: re.search(r"\w+Join", df._jdf.queryExecution().executedPlan().toString()).group(0)
print("nested:", op(nested), "| pairs compared:", f"{orders.count() * promos.count():,}")
print("binned:", op(binned), "| pairs compared:", f"{candidates.count():,}")
assert nested.count() == binned.count()
print("result rows, both:", f"{binned.count():,}")
```

**Output (from an actual run)**

```text
nested: BroadcastNestedLoopJoin | pairs compared: 160,000,000
binned: BroadcastHashJoin | pairs compared: 918,360
result rows, both: 479,340
```

**How large should a bin be?** Too small, and long promotions are repeated many times. Too large, and each bin holds many pairs that do not match. Start with the typical length of a range. A few very long ranges, such as a promotion for a whole year, belong in a separate join.

**On Databricks you can often let the engine do it.** The *range join optimisation* uses the same idea. In Databricks SQL it is automatic, and the bin size is derived from a sample. On clusters you can give a hint. For timestamps the bin size is in seconds:

*SQL · Not executed here*

```sql
SELECT /*+ RANGE_JOIN(p, 7200) */ o.order_id, p.promo_id
FROM kirana_prod.silver.orders o
JOIN kirana_prod.silver.promotions p ON o.order_ts >= p.start_ts AND o.order_ts < p.end_ts;
```

Know the manual version anyway. It explains the hint, and it works where the optimisation does not apply. For example, it requires equal data types on both sides, and for outer joins it supports only certain forms.

### B3. Four hundred stores, four hundred jobs

**Situation.** A report per store takes 3 hours 20 minutes on a cluster with 16 workers. The Spark UI shows a cluster that is mostly idle.

**Evidence.** The jobs page lists 400 short jobs, one after another. The code came from a pandas script:

*Python · Not executed here*

```python
for store_id in store_ids:                                  # 400 stores
    df = orders.filter(F.col("store_id") == store_id)
    summary = df.groupBy("order_date").agg(F.sum("total_amount"))
    summary.write.mode("append").saveAsTable("kirana_prod.gold.store_daily")
```

**Diagnosis.** At 30 seconds each, 400 jobs in sequence need 200 minutes. Each job plans, starts, reads and commits, and most of that is fixed cost. More workers make each small job only a little faster. The loop also creates 400 table versions and 400 groups of small files.

*PySpark · Tested on local Spark*

```python
import time
from pyspark.sql import functions as F

orders = spark.range(0, 400_000, 1, 2).withColumn("store_id", F.col("id") % 40).withColumn("amount", F.col("id") % 97)
orders.groupBy("store_id").agg(F.sum("amount")).collect()                  # warm up, so the comparison is fair

t = time.perf_counter()
loop = {s: orders.where(F.col("store_id") == s).agg(F.sum("amount")).first()[0] for s in range(40)}
t_loop = time.perf_counter() - t

t = time.perf_counter()
grouped = {r["store_id"]: r["x"] for r in orders.groupBy("store_id").agg(F.sum("amount").alias("x")).collect()}
t_group = time.perf_counter() - t

assert loop == grouped
print(f"40 jobs in a loop: {t_loop:.1f} s; one grouped job: {t_group:.2f} s")
```

**Output (from an actual run)**

```text
40 jobs in a loop: 36.5 s; one grouped job: 0.64 s
```

**Remedy.** `groupBy("store_id", "order_date")` and one write. If each store needs a *file* of its own, use one write with `partitionBy("store_id")` to a volume. If each store needs Python code, such as a forecast, use `applyInPandas` with the store as the group. The loop then runs on the workers and not on the driver.

**When is a loop correct?** When the iterations are really different work, such as 50 source tables with different schemas. Then run them in parallel with a For Each task, so that one failure does not stop the rest.

**Tell it in an interview.** "The cluster was idle, so it was no resource problem. The driver was handing out work in single pieces."

### B4. A table joined with its own maximum

**Situation.** For each order, the pipeline needs the latest status. The query groups 3 billion status events to find the maximum time per order, and joins the result back to the 3 billion rows. It spills 900 GB.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F, Window
import re

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.enabled", "false")
ev = (spark.range(0, 60_000, 1, 2)
      .select((F.col("id") % 15_000).alias("order_id"), F.col("id").alias("event_ts"), F.col("id").alias("seq"),
              F.element_at(F.array(F.lit("PLACED"), F.lit("PACKED"), F.lit("OUT"), F.lit("DELIVERED")),
                           (F.floor(F.col("id") / 15_000) + 1).cast("int")).alias("status")))

latest = ev.groupBy("order_id").agg(F.max("event_ts").alias("event_ts"))
self_join = ev.join(latest, ["order_id", "event_ts"]).select("order_id", "status")

w = Window.partitionBy("order_id").orderBy(F.desc("event_ts"), F.desc("seq"))
window = ev.withColumn("rn", F.row_number().over(w)).where("rn = 1").select("order_id", "status")
max_by = ev.groupBy("order_id").agg(F.max_by("status", F.struct("event_ts", "seq")).alias("status"))

def cost(df):
    plan = df._jdf.queryExecution().executedPlan().toString()
    return f"shuffles {len(re.findall('Exchange hashpartitioning', plan))}, scans {len(re.findall('Range ', plan))}, sorts {len(re.findall('Sort ', plan))}"

for name, df in [("self join", self_join), ("window", window), ("max_by", max_by)]:
    print(f"{name:10}", cost(df), "| rows", df.count())
assert sorted(self_join.collect()) == sorted(window.collect()) == sorted(max_by.collect())
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10485760")
spark.conf.set("spark.sql.adaptive.enabled", "true")
```

**Output (from an actual run)**

```text
self join  shuffles 3, scans 2, sorts 2 | rows 15000
window     shuffles 1, scans 1, sorts 2 | rows 15000
max_by     shuffles 1, scans 1, sorts 2 | rows 15000
```

**Which one to choose?** The window reads and shuffles the table once, but sorts all events. `max_by` can combine rows *before* the shuffle, so only one small row per order and input partition is moved. The plan of `max_by` still shows sorts, because Spark aggregates text values with a sort-based method. The gain is that the second sort sees only the rows that remain after the first aggregation. Choose `max_by` when you need a few columns, and the window when you need the whole row or the top three.

**A correctness bonus.** The self join has an old error: two events with the same timestamp give two rows for one order. The other versions use `seq` to break the tie. In this test there are no ties, so all three agree. In production they did not, and 0.2% of orders were duplicated. *When you tune, compare the results as well as the time. Sometimes the old version is the wrong one.*

### B5. Fourteen metrics, fourteen scans

**Situation.** A daily summary table has 14 metrics. Each came as a separate request over two years, and each developer added one more subquery. The job reads the same 4 TB table 14 times.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
import re

base = spark.range(0, 100_000, 1, 2).selectExpr("id", "id % 10 AS store_id", "id % 7 AS method", "id % 25 = 0 AS cancelled", "id % 500 AS amount")
base.createOrReplaceTempView("facts")

many = spark.sql("""
  SELECT a.store_id, a.orders, b.cancelled, c.upi_amount FROM
    (SELECT store_id, count(*) AS orders FROM facts GROUP BY store_id) a
    JOIN (SELECT store_id, count(*) AS cancelled FROM facts WHERE cancelled GROUP BY store_id) b USING (store_id)
    JOIN (SELECT store_id, sum(amount) AS upi_amount FROM facts WHERE method = 1 GROUP BY store_id) c USING (store_id)""")
one = spark.sql("""
  SELECT store_id, count(*) AS orders, count_if(cancelled) AS cancelled,
         sum(amount) FILTER (WHERE method = 1) AS upi_amount
  FROM facts GROUP BY store_id""")

scans = lambda df: len(re.findall(r"Range \(", df._jdf.queryExecution().executedPlan().toString()))
print("separate subqueries:", scans(many), "scans,", many.count(), "stores")
print("one pass:           ", scans(one), "scan, ", one.count(), "stores")
```

**Output (from an actual run)**

```text
separate subqueries: 3 scans, 2 stores
one pass:            1 scan,  10 stores
```

The two results have a different number of stores. This is not a mistake in the test. The inner joins drop every store without a cancelled order, and the single pass keeps it with a zero. The old summary had the same defect: stores with a perfect day were missing from the report.

**Remedy.** One pass with `count_if` and `FILTER`. Metrics with another grain, such as distinct customers per month, stay separate. `COUNT(DISTINCT ...)` over several columns in the same pass has its own cost (question 19 in Part 3).

**How to introduce it.** This rewrite changes numbers, so it is not only a tuning. Run both versions for a week, show the business the stores that were missing, and let them approve the new result.
### B6. A MERGE that reads everything

**Situation.** Every 15 minutes, 200,000 changed orders are merged into a table with 2 billion rows (3 TB). Each merge takes 13 minutes. Soon it will take longer than its interval.

**Evidence.** From `DESCRIBE HISTORY`, column `operationMetrics`:

```text
numSourceRows           200,114
numTargetFilesAdded       3,870
numTargetFilesRemoved     3,902        <- 3,902 of 12,400 files rewritten for 0.01% of the rows
scanTimeMs              402,000        <- 6.7 minutes to find the matching rows
rewriteTimeMs           351,000        <- 5.9 minutes to write
```

**Diagnosis: two separate costs.** *Finding* is slow because the condition is only `t.order_id = s.order_id`, and nothing tells Delta which files can be skipped. *Writing* is slow because the 200,000 rows are spread over a third of the files, and each touched file is written again.

**Step 1: help it find.** Orders change within a few days after they are placed. Add the date to the condition:

*SQL · Not executed here*

```sql
MERGE INTO kirana_prod.silver.orders t
USING changes s
ON  t.order_id = s.order_id
AND t.order_date = s.order_date
AND t.order_date >= DATE '2026-12-10'          -- a constant, calculated from MIN(order_date) of the changes
WHEN MATCHED AND s.seq > t.seq THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

**Stop before you deploy this.** The new condition is safe only if `order_date` never changes for an order. If the source corrects a date from 11 to 12 December, then the old row does not match, and the row is *inserted a second time*. This is the classic mistake in this tuning:

*SQL · Tested on local Spark*

```sql
WITH target AS (SELECT * FROM VALUES (1, DATE '2026-12-11', 500), (2, DATE '2026-12-12', 300) AS t(order_id, order_date, amount)),
changes AS (SELECT * FROM VALUES (1, DATE '2026-12-12', 500), (2, DATE '2026-12-12', 350) AS s(order_id, order_date, amount))
SELECT s.order_id, 'key only' AS merge_condition, IF(t.order_id IS NULL, 'INSERT', 'UPDATE') AS action
FROM changes s LEFT JOIN target t ON t.order_id = s.order_id
UNION ALL
SELECT s.order_id, 'key and date', IF(t.order_id IS NULL, 'INSERT  <- duplicate order', 'UPDATE')
FROM changes s LEFT JOIN target t ON t.order_id = s.order_id AND t.order_date = s.order_date
ORDER BY merge_condition DESC, order_id;
```

**Output (from an actual run)**

| order_id | merge_condition | action |
|---|---|---|
| 1 | key only | UPDATE |
| 2 | key only | UPDATE |
| 1 | key and date | INSERT  <- duplicate order |
| 2 | key and date | UPDATE |

Prove the assumption first: count orders with more than one date in the change history. If there are any, use only the range condition, with a lower bound that covers *both* the old and the new date. Or build a stable date, such as the date of the first event.

**Step 2: write less.** Enable deletion vectors, so that a changed row is marked and the file is not rewritten in the `MERGE` itself. Cluster by `order_date` and `order_id` with liquid clustering, so that changed rows sit in few files.

**Step 3: ask about the need.** Is 15 minutes a requirement? If the consumers refresh each hour, four merges can become one, at almost the same cost as a single merge today.

**Expected result, as a calculation.** If changes concern orders of the last 14 days, and the table holds two years evenly, then about 14 of 730 days remain to be read, or 2%. Do not promise 50 times faster. The merge also has fixed costs, and the shuffle of the source remains. Promise "well below the interval", and then measure.

**Tell it in an interview.** Mention the trap before you are asked. "Adding the partition date to the merge key is the standard advice, and it creates duplicates if the date can change. I checked this first."

### B7. Dashboards at nine o'clock

**Situation.** Between 09:00 and 09:20, 300 store managers open the same dashboard. Pages take 70 seconds. At 09:30 the same page takes 4 seconds. Someone proposes a warehouse two sizes larger.

**Evidence.**

```text
Query history 09:05        median execution time 2.8 s      median waiting time in queue 61 s
Dashboard                  18 tiles, so 18 queries per page
Peak queued queries        640
Cache                      0% of results from cache: every query contains current_timestamp()
```

**Diagnosis.** The execution time is fine. The queries *wait*. A larger warehouse makes a query of 2.8 seconds a little faster and does not remove the queue. Separate these two values first, because they lead to opposite actions:

| Symptom | Meaning | Action |
|---|---|---|
| Long execution, no queue, spill | One query is too heavy | Larger size, or a better query |
| Short execution, long queue | Too many queries at once | More clusters, or fewer queries |

**How much capacity is needed?** Little's law gives the answer: average number of running queries = arrival rate × duration.

*Python · Tested*

```python
managers, tiles, minutes, seconds_per_query = 300, 18, 20, 2.8
arrivals = managers * tiles / (minutes * 60)
running = arrivals * seconds_per_query
print(f"today:       {arrivals:.1f} queries per second -> {running:.0f} running on average")
tiles_after, seconds_after, cache_hit = 5, 0.6, 0.0
running_after = managers * tiles_after / (minutes * 60) * seconds_after * (1 - cache_hit)
print(f"after change: {managers * tiles_after / (minutes * 60):.2f} queries per second -> {running_after:.1f} running on average")
peak = 4                                                        # assumption: the first minutes are 4 times the average
print(f"peak: {running * peak:.0f} before, {running_after * peak:.0f} after")
```

**Output (from an actual run)**

```text
today:       4.5 queries per second -> 13 running on average
after change: 1.25 queries per second -> 0.8 running on average
peak: 50 before, 3 after
```

For classic and pro warehouses, the documentation recommends one cluster for each 10 concurrent queries. The peak before the change would therefore need about five clusters, and after the change one is enough. Serverless warehouses decide by predicted load and start clusters faster, but the same calculation tells you what you will pay for.

**Remedy, cheapest first.**

1. **Fewer queries.** The 18 tiles are based on four groups of data. Dashboard tiles that share a dataset can share its result. Five datasets replace 18.
2. **Cheaper queries.** The tiles aggregate 400 million rows each time. A materialized view per store and hour reduces this to some thousand rows.
3. **Results that can be reused.** `current_timestamp()` in the text makes each result unique. Filter with a date parameter or `current_date()` instead. For 300 managers with 300 different stores, the result cache still helps only on a second visit. So do not include it in the plan, which is why the calculation above uses 0%.
4. **More clusters.** Raise the maximum number for the remaining peak.
5. **Avoid the peak.** Send the summary at 08:45 as a scheduled subscription. Many managers will not open the page.

**Tell it in an interview.** "The proposal was a bigger warehouse. The queue time was 20 times the execution time, so the problem was the number of queries. We reduced 18 queries per page to five and needed fewer clusters than before."

### B8. A stream that needs 45 seconds for almost nothing

**Situation.** Order tracking must show changes within 10 seconds. The stream processes only 600 events per second, and still each batch takes 45 seconds. The cluster is oversized already.

**Evidence.** From `query.lastProgress`:

```text
numInputRows        27,000
durationMs:  latestOffset 300 | queryPlanning 900 | addBatch 42,800 | walCommit 400 | commitOffsets 350
stateOperators:  numRowsTotal 180,000 | shuffle partitions 800
sink: foreachBatch with MERGE into silver.orders (60 million rows, not clustered), then OPTIMIZE
```

**Diagnosis.** 27,000 rows in 45 seconds is nothing for Spark. So the time is not in the data. It is in the fixed cost per batch, which is the same for 27 rows or 27 million. Read the evidence for it:

- **800 state partitions for 180,000 keys.** Each batch starts 800 tasks and commits 800 state stores, with 225 keys in each.
- **`OPTIMIZE` in each batch.** It was added when small files became a problem. It now runs 1,900 times a day.
- **`MERGE` without a prunable condition.** Each batch searches the whole table.

A stream like this also has a feedback loop. Long batches collect more rows, and more rows make longer batches.

**Remedy.**

| Change | Effect | Cost |
|---|---|---|
| Move `OPTIMIZE` to predictive optimisation or a separate job | Removes the largest fixed part | None |
| Cluster the target by `order_id`, limit the merge to recent orders | Fewer files per batch | Check the trap in case B6 |
| 16 to 32 state partitions | Fewer tasks and commits | The number is stored in the checkpoint. Before Databricks Runtime 18 LTS, this needs a new checkpoint |
| Append to a table instead of merging, and derive the latest status in a view | No merge at all | Readers do more work |
| Real-time mode for an alert path | Latency far below a second for supported queries | Another compute setup, limits on operators and sinks |

**Order of the work.** First remove `OPTIMIZE`, because it needs no migration. Measure again. Then change the merge. Change the state partitions last, because this touches the checkpoint. Often the second step is enough.

**The question that comes before all this.** Who needs 10 seconds? If the customer's app shows the order status, it should not read from a merged Delta table at all. Serve it from an operational database (decision E4), and let the lakehouse table be one minute old.

**Tell it in an interview.** "I divided rows by seconds and got 600 per second. No Spark cluster needs help with that. So I looked for costs that do not depend on the number of rows."

### B9. Three years recalculated every night

**Situation.** The gold table `customer_daily_spend` is rebuilt from three years of orders each night. It takes 4 hours and grows each month. Almost all of the result is identical to the day before.

**Remedy.** Calculate only the dates that can have changed. The usual first attempt is "only yesterday". It is wrong, because an order from Friday can be cancelled on Monday. The right unit is **the set of dates touched by new changes**:

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F

cols = "order_id INT, order_date STRING, customer_id INT, amount INT, status STRING"
day1 = spark.createDataFrame([(1, "2026-12-18", 1, 100, "OK"), (2, "2026-12-18", 2, 200, "OK"), (3, "2026-12-19", 1, 300, "OK"),
                              (4, "2026-12-20", 2, 50, "OK")], cols)
# Next run: order 2 was cancelled after two days, order 5 is new, order 6 arrived late for 19 December
changes = spark.createDataFrame([(2, "2026-12-18", 2, 200, "CANCELLED"), (5, "2026-12-21", 1, 70, "OK"), (6, "2026-12-19", 2, 90, "OK")], cols)
day2 = day1.join(changes, "order_id", "left_anti").unionByName(changes)

def spend(orders):
    return orders.where("status = 'OK'").groupBy("order_date", "customer_id").agg(F.sum("amount").alias("spend"))

gold_before = spend(day1)
affected = changes.select("order_date").distinct()
recalculated = spend(day2.join(F.broadcast(affected), "order_date"))
gold_incremental = gold_before.join(affected, "order_date", "left_anti").unionByName(recalculated)

yesterday_only = gold_before.where("order_date <> '2026-12-21'").unionByName(spend(day2.where("order_date = '2026-12-21'")))
full = sorted(map(tuple, spend(day2).collect()))
print("affected dates:", sorted(r[0] for r in affected.collect()))
print("incremental equals full rebuild:  ", sorted(map(tuple, gold_incremental.collect())) == full)
print("'yesterday only' equals full:     ", sorted(map(tuple, yesterday_only.collect())) == full)
```

**Output (from an actual run)**

```text
affected dates: ['2026-12-18', '2026-12-19', '2026-12-21']
incremental equals full rebuild:   True
'yesterday only' equals full:      False
```

Note one detail. After the cancellation, customer 2 has no valid order on 18 December, and the old gold row must *disappear*. The method "remove the date, insert the new result" handles this. A `MERGE` on the result would leave the old row, unless it has a clause for rows that no longer exist in the source.

In production, take the affected dates from the change data feed, and write with one statement:

*SQL · Not executed here*

```sql
-- date_list comes from table_changes(...), including the old date of rows whose date was changed
INSERT INTO kirana_prod.gold.customer_daily_spend
REPLACE WHERE order_date IN (DATE '2026-12-18', DATE '2026-12-19', DATE '2026-12-21')
SELECT order_date, customer_id, SUM(total_amount) FROM kirana_prod.silver.orders
WHERE status = 'DELIVERED' AND order_date IN (DATE '2026-12-18', DATE '2026-12-19', DATE '2026-12-21')
GROUP BY order_date, customer_id;
```

**Or do not write it at all.** A materialized view on serverless compute keeps such an aggregate up to date and decides by itself between incremental and full refresh. Choose it when the query is supported for incremental refresh. Choose your own code when you need control over the dates, or when the logic is not supported.

**When does a full rebuild stay the better choice?** When it is cheap, say below ten minutes. It has no state, corrects itself, and nobody needs to understand it. Also keep a monthly full rebuild as a comparison: if it differs from the incremental table, you have found an error in the incremental logic.
## C. Data migration scenarios

Day 25 gives the general method: discover, classify, pilot, waves, parallel run, switch off. These four cases are about the part that fails in practice, which is moving data *while it continues to change*.

| Case | Source | Core difficulty |
|---|---|---|
| C1 | Live Oracle database, 12 TB | No gap and no overlap between history and changes |
| C2 | Hadoop cluster, 300 TB | Transfer time, old file formats, wrong dates |
| C3 | Self-managed Kafka to Event Hubs | Offsets do not move with the data |
| C4 | External, over-partitioned Delta tables | Change of layout with readers and writers online |

### C1. Move a live Oracle database without losing a change

**Situation.** KiranaKart's order system runs on Oracle: 12 TB, 340 tables, about 2,000 changes per second at peak. The reports must move to Databricks. The database cannot be stopped, and the DBA allows no heavy queries between 08:00 and 23:00. The old warehouse stays in use for three months.

**The central problem.** The initial copy needs days. During this time, rows change. If you copy first and start reading changes afterwards, the changes in between are lost. If you start the change stream first, some changes are already in the copy, and applying them again can move rows *backwards*.

**The solution is a planned overlap with a version number.** Oracle numbers each committed change with an increasing *system change number* (SCN).

```text
time ------------------------------------------------------------------------------>
 1. start capturing changes at SCN 1000 (only store them, do not apply)
 2.        copy the tables AS OF SCN 1200    |====== takes four days ======|
 3.                                                                         apply all stored changes,
                                                                            a change wins only if its SCN
                                                                            is higher than the row's SCN
```

The rule in step 3 makes the overlap from 1000 to 1200 harmless. A simulation shows the three variants:

*Python · Tested*

```python
changes = [  # (scn, order_id, operation, status)
    (1010, 1, "U", "PACKED"), (1150, 2, "U", "PACKED"), (1190, 1, "U", "DELIVERED"),
    (1250, 3, "I", "PLACED"), (1300, 2, "D", None), (1350, 3, "U", "PACKED"), (1400, 1, "U", "RETURNED")]
start = {1: "PLACED", 2: "PLACED"}

def replay(state, chosen, check_scn):
    state = dict(state)                                  # order_id -> (scn, status); status None marks a delete
    for scn, key, op, status in chosen:
        if check_scn and key in state and state[key][0] >= scn:
            continue
        state[key] = (scn, None if op == "D" else status)
    return state

visible = lambda s: {k: v[1] for k, v in sorted(s.items()) if v[1] is not None}
truth = visible(replay({k: (0, v) for k, v in start.items()}, changes, True))
snapshot = replay({k: (0, v) for k, v in start.items()}, [c for c in changes if c[0] <= 1200], True)

late_start = visible(replay(snapshot, [c for c in changes if c[0] > 1300], True))          # capture began after the copy
overlap = visible(replay(snapshot, [c for c in changes if c[0] > 1000], True))
print("truth:                      ", truth)
print("changes started after copy: ", late_start, "-> correct:", late_start == truth)
print("overlap with SCN rule:      ", overlap, "-> correct:", overlap == truth)

moment = visible(replay(snapshot, [c for c in changes if 1000 < c[0] <= 1160], False))      # no SCN rule, seen half way
print("no SCN rule, during replay: ", moment, "-> order 1 went back from", visible(snapshot)[1])
```

**Output (from an actual run)**

```text
truth:                       {1: 'RETURNED', 3: 'PACKED'}
changes started after copy:  {1: 'RETURNED', 2: 'PACKED', 3: 'PACKED'} -> correct: False
overlap with SCN rule:       {1: 'RETURNED', 3: 'PACKED'} -> correct: True
no SCN rule, during replay:  {1: 'PACKED', 2: 'PACKED'} -> order 1 went back from DELIVERED
```

Look at the second line. Order 2 was deleted at SCN 1300, while the copy was running. The delete was never seen, so the order lives for ever in the new system. The row count is almost right, which makes this kind of error hard to find.

**Choose the tool for the changes.**

| Option | Fits | Limits |
|---|---|---|
| Query-based connector in Lakeflow Connect | Oracle is a supported source. Needs only a column such as `UPDATED_AT` that always increases | Sees only the latest state between two runs. Queries load the database. Tracking of physical deletes is in Beta |
| Log-based CDC tool (for example Oracle GoldenGate or Debezium) into Event Hubs or files, then `AUTO CDC` | Every change, including deletes; small load on the database | Another product with licence, operation and rights on the redo log |
| Lakehouse Federation | Reading small reference tables without a copy | Each query loads the source |
| Nightly full export | Tables up to some million rows without an update column | A day old |

Here: log-based CDC for the 25 tables with many changes, query-based ingestion for about 200, full export for the small rest. Do not use one method for 340 tables because it looks tidy.

**The copy itself.** Export at one fixed SCN with a flashback query (`SELECT ... AS OF SCN 1200`), split by primary key ranges, at night. Flashback needs enough undo history for the time of the export. Four days are usually too long for one snapshot, so copy large tables one by one, *each with its own SCN*. This is allowed, because the SCN rule works per row.

**Types to decide before the first copy:**

| Oracle | Risk | Decision |
|---|---|---|
| `NUMBER` without precision | Can hold up to 38 digits. Drivers choose different targets | Measure the real maximum, then set `DECIMAL(p,s)` per column |
| `DATE` | Contains a time of day | `TIMESTAMP_NTZ`, or `TIMESTAMP` with a documented time zone. Not `DATE` |
| Empty string | Oracle stores it as `NULL` | New sources can deliver real empty strings, so filters need both |
| `CHAR(10)` | Filled with spaces | `rtrim` in bronze to silver, for keys above all |

**Switch-over.** The two systems run in parallel for each domain. Reports are compared daily. After ten consecutive days without an unexplained difference, the domain owner signs, and the old report becomes read-only. Four weeks later it is deleted.

**What to compare.** Counts alone would not have found order 2 quickly in 200 million rows. Compare the *set of keys* per day, in both directions. The function in Day 25 does this.

**Tell it in an interview.** "I start the change capture before the copy and make the overlap harmless with the SCN. The two typical losses are deletes during the copy, and old changes that overwrite newer rows. I test for both."

### C2. Bring 300 TB out of Hadoop

**Situation.** The lease for a data centre ends in eight months. A Hadoop cluster holds 300 TB in 5,200 Hive tables: Parquet, ORC, and some text files. The line to Azure has 1 Gbit per second. The project plan says: "Copy the data: 3 weeks".

**First check: can the plan work?**

*Python · Tested*

```python
def days(terabytes, gbit_per_s, usable):
    return terabytes * 1e12 * 8 / (gbit_per_s * 1e9 * usable) / 86400

for tb, line in [(300, 1), (300, 10), (90, 1)]:
    print(f"{tb} TB over {line} Gbit/s at 60% use: {days(tb, line, 0.6):.0f} days")
```

**Output (from an actual run)**

```text
300 TB over 1 Gbit/s at 60% use: 46 days
300 TB over 10 Gbit/s at 60% use: 5 days
90 TB over 1 Gbit/s at 60% use: 14 days
```

The plan fails on the first line. There are three ways out, and the best is the first:

1. **Move less.** Access logs of the last 13 months usually show that a large part of the tables is not read. In this project, 90 TB are in use. The rest goes to an archive with the lowest priority, or is deleted with a signature from the owner.
2. **Ship disks.** Azure Data Box is made for this. Microsoft describes it as suitable for more than 40 TB when the network is limited. The newer devices hold 120 or 525 TB of usable data.
3. **Rent a larger line** for three months, for example a 10 Gbit ExpressRoute.

A usual combination: history on Data Box, then the difference of the last weeks over the line with `distcp -update`. Encrypt before shipping, and check the hashes on arrival.

**Second step: from files to Delta tables.**

| Method | Copies data? | Choose it when |
|---|---|---|
| `CONVERT TO DELTA` | No. It writes a transaction log beside the Parquet files | One-time conversion, and nobody writes the Parquet files any more |
| `CREATE TABLE ... CLONE` from Parquet or Iceberg (Public Preview) | Deep clone: yes. Only new files when repeated | The old jobs still write for some weeks |
| `CREATE TABLE ... AS SELECT` | Yes, and it rewrites | Layout, types or partitions should change, or the source is ORC or text |

*SQL · Not executed here*

```sql
-- The old Hive job still writes this table. Repeat each night until the switch-over.
-- The source is a Hive table in Unity Catalog through federation.
CREATE OR REPLACE TABLE kirana_prod.bronze.clickstream CLONE hive_fed.web.clickstream;
```

Two rules for the clone. It is one-way: anything written to the target is replaced at the next run. And a partitioned Parquet table must be cloned by table name, not by path.

For most tables that remain in use, `CREATE TABLE AS SELECT` is the better investment. The old layout, such as partitions by hour with files of 2 MB, was made for another engine. If you copy it, you also copy the problem.

**Third step: errors that only old Hadoop data has.**

- **Dates shifted by some days.** Old Hive and Spark 2 used a different calendar for dates before 15 October 1582. Values such as `0001-01-01` as a "no date" marker can therefore shift by two days. Spark raises an error for ambiguous Parquet files and asks you to choose with `spark.sql.parquet.datetimeRebaseModeInRead`. Use `LEGACY` for files that Hive or Spark 2 wrote. Better: replace markers by `NULL`.
- **Timestamps shifted by 5 hours 30 minutes.** Hive and Impala stored Parquet timestamps differently, some in UTC and some in local time. Take one known order from each writing application and compare its time with the source system. Do not decide this from documentation.
- **One table, different schemas.** Hive stores a schema for each partition. The 2019 files may hold `amount` as a string, and the 2023 files as a decimal. Read partitions in groups with the same schema and cast to the target.
- **Text files with `\N`.** This is Hive's sign for null. Without the option `nullValue="\\N"` it arrives as text.

**Fourth step: the code.** 5,200 tables have jobs behind them. That is case D2.

**Tell it in an interview.** "I calculated the transfer before I discussed tools. 46 days at realistic use of the line. That changed the project: we asked what is used, and 300 TB became 90."

### C3. Move a live event stream to another broker

**Situation.** 14 producers write to a self-managed Kafka cluster, and nine Databricks streams read from it. The cluster will be replaced by Azure Event Hubs, which offers a Kafka-compatible endpoint. There is no maintenance window. Payment events must not be lost or counted twice.

**What does not move.** A streaming checkpoint contains offsets of a *specific* topic in a specific cluster. Offset 5,000,000 on the old broker means nothing on the new one. The documentation lists a change of the subscribed topic as a change that needs a new checkpoint. Therefore the question is not "how do I convert the checkpoint" but "how do I make an overlap harmless".

**Options.**

| Approach | Advantage | Disadvantage |
|---|---|---|
| Stop all producers, drain, switch | Simple | Needs a window. 14 teams at the same moment |
| Producers write to both brokers | Consumers can move at leisure | Two writes are not atomic, so the copies differ after errors |
| Mirror the old topics into the new broker (for example with MirrorMaker 2) | Producers and consumers move independently | One more system for some weeks. Mirrored events can arrive twice |
| Consumers read both brokers during the change | No change for producers | Each consumer needs two sources and deduplication |

**Decision: the last one, producer by producer.** Each stream reads both brokers into one bronze table. Each event carries an `event_id` from the producer, so it does not matter where it came from, or whether it came twice.

*Python · Not executed here*

```python
def read(options, source_name):
    return (spark.readStream.format("kafka").options(**options)
            .option("subscribe", "payments").load()
            .selectExpr("CAST(value AS STRING) AS body", f"'{source_name}' AS broker", "topic", "partition", "offset", "timestamp"))

both = read(old_kafka, "kafka_old").unionByName(read(event_hubs, "event_hubs"))
# foreachBatch: parse, then MERGE into bronze.payments ON event_id, WHEN NOT MATCHED THEN INSERT
```

The merge condition also needs a time limit for pruning, such as `t.event_date >= current_date() - 3`. The event date comes from the producer and never changes for an event, so the trap from case B6 does not exist here.

*Python · Tested*

```python
import random
random.seed(7)
events = [f"pay-{i}" for i in range(1000)]
moved_at = {p: random.randint(300, 700) for p in range(14)}                    # each producer moves at another moment
old = [e for i, e in enumerate(events) if i < moved_at[i % 14] + 5]            # 5 positions of double writing for safety
new = [e for i, e in enumerate(events) if i >= moved_at[i % 14]]
arrivals = old + new + random.sample(new, 20)                                  # plus some redelivered events
random.shuffle(arrivals)

bronze = {}
for e in arrivals:
    bronze.setdefault(e, "inserted")                                           # MERGE ... WHEN NOT MATCHED THEN INSERT
print("events produced", len(events), "| arrivals", len(arrivals), "| rows in bronze", len(bronze))
assert set(bronze) == set(events)
```

**Output (from an actual run)**

```text
events produced 1000 | arrivals 1027 | rows in bronze 1000
```

**The sequence.**

1. Deploy the streams with two sources and a **new** checkpoint. Start both sources from a timestamp one hour in the past. The merge removes the repeated hour.
2. Move one unimportant producer. Compare counts per producer and hour for two days.
3. Move the others in groups. Payments last.
4. The old topics are empty for longer than their retention time. Then remove the old source. This is again a change in the number of sources. With *source naming* (Databricks Runtime 18.2 and higher), the checkpoint can be kept. On earlier runtimes, repeat step 1 with one source.
5. Switch off the old cluster two weeks later.

**Stateful streams.** If the stream has a window aggregation, one empty source can hold back the watermark of the other (Day 10). For this reason, let the double source end in a simple, stateless bronze stream. The aggregations read bronze and do not notice the migration.

**Tell it in an interview.** "Offsets are local to a broker, so I did not try to translate them. The producers' event ID made the overlap harmless, and after that each of the 14 teams could move on its own day."

### C4. 292,000 partitions, and nobody may notice

**Situation.** The table `orders` is an external Delta table with 5 TB, partitioned by date and store: 730 days × 400 stores = 292,000 partitions. The average partition holds 17 MB. Queries spend more time on listing files than on reading. 60 jobs and three Power BI models read the table, and a stream writes to it. Some readers use the path instead of the table name. Target: a managed table with liquid clustering.

**The old way** was to build a second table, copy, stop the writers, copy the rest and swap names. This works, but it breaks grants, history, streams and path readers.

**The current way has two commands.** Check the conditions of each before you use it.

*SQL · Not executed here*

```sql
-- 1. External to managed. Needs Databricks Runtime 17.3 LTS or higher, or serverless.
ALTER TABLE kirana_prod.silver.orders SET MANAGED;

-- 2. Partitions to liquid clustering. Needs Databricks Runtime 18.1 or higher.
ALTER TABLE kirana_prod.silver.orders REPLACE PARTITIONED BY WITH CLUSTER BY (order_date, store_id);
OPTIMIZE kirana_prod.silver.orders;
```

What the documentation says about `SET MANAGED`:

| Point | Behaviour |
|---|---|
| Name, grants, views, history | Are kept |
| Copying the data | Without downtime. About 1.5 hours for 10 TB on a cluster with 256 cores |
| Switch | Writers are blocked for a short time, about 1 to 5 minutes for 10 TB |
| Readers on old runtimes | May have an interruption. Runtime 15.4 LTS or higher is recommended for all |
| Access by path | Is redirected, with a small loss of speed |
| Way back | A roll back to an external table is possible |

A variant, `SET MANAGED IN PLACE`, does not copy the data. It was in Beta in December 2026, does not redirect access by path, and enables catalog commits. This table has path readers, so the variant is excluded.

**The plan.**

1. **Find readers and writers** from the audit log and lineage: names, runtimes, and who uses the path. Upgrade old clusters first. This takes three weeks, and the command takes an hour.
2. **Test on a copy.** Make a deep clone, run both commands, and run the ten most important queries before and after.
3. **Pause** scheduled `OPTIMIZE` jobs. The documentation asks for this during the conversion.
4. **Convert** in a quiet hour. Let the stream retry after the short block.
5. **Cluster** with a second command on another day. Two changes on one day make it impossible to say which one caused a problem.
6. Watch for a week. Then change path readers to names, one by one.

**Why these clustering keys?** Queries filter by date and often by store. Keeping the old partition columns as keys also makes the first `OPTIMIZE` cheaper, because the data already has this order. The documentation warns that very different keys start a large rewrite.

**The effect on code.** After the change, statements such as `INSERT OVERWRITE ... PARTITION (order_date = ...)` no longer have partitions to work with. Search the 60 jobs for `PARTITION (` and replace them with `REPLACE WHERE` or `REPLACE USING` *before* the conversion. Both forms also work on the partitioned table.

**Tell it in an interview.** "The commands were one hour of work. The three weeks before went into finding readers on old runtimes and jobs that wrote to partitions by name."
## D. Code migration scenarios

Moving code is not translation. Two programs with the same text can behave differently, and a correct migration can look completely different from the original. The method for all three cases:

1. **Write down what the old code does**, including its errors. Read it, but also observe it: take real inputs and outputs.
2. **Turn these into a test** before any new code exists. This is the *golden data set*.
3. **Choose the right target form.** Set-based SQL, a pipeline, or Python. Not automatically the form of the original.
4. **Convert**, by hand or with a tool, and run the test.
5. **Run in parallel**, compare, explain each difference, and let the owner decide on old errors.

**Where tools fit.** *Genie Migrate* converts T-SQL, Snowflake, Redshift, Oracle, BigQuery and Teradata SQL into Databricks SQL or notebooks. Conversion of Informatica PowerCenter exports to notebooks, the analysis of dependencies and the validation of data are in Beta. It checks syntax and intent, and it shows old and new code side by side. A sensible use: let it convert all 800 procedures, then spend human time on the 80 that contain real logic. It does not remove steps 1, 2 and 5.

### D1. From a T-SQL cursor to one MERGE

**Situation.** A SQL Server procedure calculates loyalty points each night. It needs 5 hours for 900,000 events. The rules: one point for each full 100 rupees, double points in the first 30 days after signup, points can be spent, and **the balance is never higher than 20** (kept small here for the example).

**The legacy code:**

```text
CREATE PROCEDURE dbo.usp_award_points AS
BEGIN
  DECLARE @cust INT, @kind CHAR(1), @amount INT, @ts DATETIME, @signup DATETIME, @pts INT, @bal INT
  DECLARE c CURSOR FOR
    SELECT e.customer_id, e.kind, e.amount, e.event_ts, c.signup_ts
    FROM dbo.loyalty_events e JOIN dbo.customers c ON c.customer_id = e.customer_id
    WHERE e.processed = 0 ORDER BY e.event_ts, e.event_id
  OPEN c
  FETCH NEXT FROM c INTO @cust, @kind, @amount, @ts, @signup
  WHILE @@FETCH_STATUS = 0
  BEGIN
    SET @pts = @amount / 100                                          -- (1)
    IF DATEDIFF(day, @signup, @ts) <= 30 AND @kind = 'e' SET @pts = @pts * 2      -- (2) (3)
    IF @kind = 'S' SET @pts = -@pts                                   -- S = spend, E = earn
    SELECT @bal = balance FROM dbo.loyalty WHERE customer_id = @cust  -- (4)
    SET @bal = CASE WHEN ISNULL(@bal, 0) + @pts > 20 THEN 20 ELSE ISNULL(@bal, 0) + @pts END   -- (5)
    UPDATE dbo.loyalty SET balance = @bal WHERE customer_id = @cust
    IF @@ROWCOUNT = 0 INSERT INTO dbo.loyalty (customer_id, balance) VALUES (@cust, @bal)
    FETCH NEXT FROM c INTO @cust, @kind, @amount, @ts, @signup
  END
  CLOSE c  DEALLOCATE c
  UPDATE dbo.loyalty_events SET processed = 1 WHERE processed = 0      -- (6)
END
```

**Read it like a reviewer.** Six places behave differently from what they seem to say:

| Place | Behaviour in SQL Server | On Databricks |
|---|---|---|
| (1) `@amount / 100` | Integer divided by integer gives an integer: 179 / 100 = 1 | `/` gives 1.79. Use `DIV` |
| (2) `DATEDIFF(day, ...)` | Counts how often midnight was crossed | `datediff(DAY, a, b)` counts complete periods of 24 hours. `datediff(b, a)` with two arguments counts calendar days |
| (3) `@kind = 'e'` | True for `'E'`, if the database uses a collation that ignores case, as many do | String comparison respects case by default |
| (4) `SELECT @bal = ...` | If no row is found, the variable **keeps its old value**, here the balance of the *previous customer* | No equivalent. This is an old error |
| (5) Upper limit after each event | The result depends on the order of events | A simple `SUM` is wrong |
| (6) No transaction | After a failure half way, the next run awards points again | Make the run idempotent |

Places (1) to (3) can be tested. The expected SQL Server results are in the text column, and the last column is what Spark calculates:

*SQL · Tested on local Spark*

```sql
SELECT '179 / 100' AS expression, '1' AS sql_server, CAST(179 / 100 AS STRING) AS spark_literal_copy, CAST(179 DIV 100 AS STRING) AS spark_correct
UNION ALL SELECT 'days from 23:00 to 01:00', '1',
  CAST(datediff(DAY, TIMESTAMP '2026-12-24 23:00:00', TIMESTAMP '2026-12-25 01:00:00') AS STRING),
  CAST(datediff(TIMESTAMP '2026-12-25 01:00:00', TIMESTAMP '2026-12-24 23:00:00') AS STRING)
UNION ALL SELECT 'E = e', 'true (case-insensitive collation)', CAST('E' = 'e' AS STRING), CAST('E' = 'e' COLLATE UTF8_LCASE AS STRING)
UNION ALL SELECT 'abc = abc with trailing space', 'true', CAST('abc' = 'abc ' AS STRING), CAST('abc' = rtrim('abc ') AS STRING)
UNION ALL SELECT 'name + NULL', 'NULL (default setting)', CAST('name' || NULL AS STRING), CAST('name' || NULL AS STRING)
UNION ALL SELECT 'ISNULL(x, 0) for NULL', '0', 'error: isnull has one argument', CAST(coalesce(NULL, 0) AS STRING);
```

**Output (from an actual run)**

| expression | sql_server | spark_literal_copy | spark_correct |
|---|---|---|---|
| 179 / 100 | 1 | 1.79 | 1 |
| days from 23:00 to 01:00 | 1 | 0 | 1 |
| E = e | true (case-insensitive collation) | false | true |
| abc = abc with trailing space | true | false | true |
| name + NULL | NULL (default setting) | NULL | NULL |
| ISNULL(x, 0) for NULL | 0 | error: isnull has one argument | 0 |

`DATEDIFF` is the dangerous one. The name and the arguments are the same, no error appears, and the result is different only for some rows.

**The limit needs real thought.** The balance is cut at 20 *after each event*. Suppose a customer has 18 points, earns 10, and spends 5. The old code gives 20 − 5 = 15. A sum gives 23, and cutting at the end gives 20. This is the reason why someone once wrote a cursor. The set-based form is to collect each customer's events in order and fold over them with `aggregate`. The test compares three versions with an exact imitation of the old procedure:

*PySpark · Tested on local Spark*

```python
from datetime import datetime as dt
from pyspark.sql import functions as F

rows = [  # event_id, customer_id, kind, amount, event_ts, signup_ts
    (1, 1, "E", 950, dt(2026, 12, 1, 9), dt(2026, 1, 1)), (2, 1, "E", 1399, dt(2026, 12, 2, 9), dt(2026, 1, 1)),
    (3, 1, "S", 500, dt(2026, 12, 3, 9), dt(2026, 1, 1)), (4, 2, "E", 179, dt(2026, 12, 3, 10), dt(2026, 11, 2, 23)),
    (5, 2, "E", 420, dt(2026, 12, 3, 23), dt(2026, 11, 2, 23)), (6, 3, "E", 310, dt(2026, 12, 4, 9), dt(2026, 6, 1))]
old_balance = {2: 3}                                         # only customer 2 already has a row

def legacy(fix_carry_over):
    table, bal = dict(old_balance), None
    for _, cust, kind, amount, ts, signup in sorted(rows, key=lambda r: (r[4], r[0])):
        pts = amount // 100
        if (ts.date() - signup.date()).days <= 30 and kind == "E": pts *= 2
        if kind == "S": pts = -pts
        if cust in table: bal = table[cust]                  # no row: bal keeps the value of the previous customer
        elif fix_carry_over: bal = 0
        bal = min(20, (bal or 0) + pts)
        table[cust] = bal
    return table

ev = spark.createDataFrame(rows, "event_id INT, customer_id INT, kind STRING, amount INT, event_ts TIMESTAMP, signup_ts TIMESTAMP")
start = spark.createDataFrame(list(old_balance.items()), "customer_id INT, balance INT")
ev.createOrReplaceTempView("loyalty_events"); start.createOrReplaceTempView("loyalty")

points = """
  WITH p AS (SELECT customer_id, event_ts, event_id,
      CAST((amount DIV 100) * IF(kind = 'E' AND {days} <= 30, 2, 1) * IF(kind = 'S', -1, 1) AS INT) AS pts FROM loyalty_events)
  SELECT p.customer_id, {total} AS balance
  FROM p LEFT JOIN loyalty l USING (customer_id) GROUP BY p.customer_id"""
fold = """aggregate(array_sort(collect_list(struct(event_ts, event_id, pts))),
                    coalesce(first(l.balance), 0), (b, e) -> least(20, b + e.pts))"""
plain = "least(20, coalesce(first(l.balance), 0) + CAST(sum(pts) AS INT))"
run = lambda **k: {r[0]: r[1] for r in sorted(spark.sql(points.format(**k)).collect())}

print("legacy, as it runs today:      ", legacy(False))
print("legacy, without error (4):     ", legacy(True))
print("new, plain SUM:                ", run(days="datediff(event_ts, signup_ts)", total=plain))
print("new, copied DATEDIFF:          ", run(days="datediff(DAY, signup_ts, event_ts)", total=fold))
new = run(days="datediff(event_ts, signup_ts)", total=fold)
print("new, correct:                  ", new)
assert new == legacy(True)
```

**Output (from an actual run)**

```text
legacy, as it runs today:       {2: 8, 1: 15, 3: 11}
legacy, without error (4):      {2: 8, 1: 15, 3: 3}
new, plain SUM:                 {1: 17, 2: 8, 3: 3}
new, copied DATEDIFF:           {1: 15, 2: 9, 3: 3}
new, correct:                   {1: 15, 2: 8, 3: 3}
```

Read the five lines slowly. The plain sum is wrong for customer 1 because of the limit. The copied `DATEDIFF` is wrong for customer 2, whose first event is 30 days and 11 hours after signup. The first line shows the old error: customer 3 is new and has no row, and therefore received the balance of customer 2 as a gift.

One more detail from the first run of this test: `DIV` returns a `BIGINT`, and `aggregate` refuses to mix it with an `INT` start value. This is why the points are cast to `INT`. Such type errors are welcome in a migration, because they stop the query and do not change a result.

**What do you do with the old error?** Do not correct it silently, because then the parallel run shows differences that nobody can explain. Reproduce the old behaviour if that is possible, prove the equality, and then correct it as a separate change. Here it cannot be reproduced sensibly in a set-based form, because it depends on the order of *different* customers. So take the other way: list all customers whose first event created a row, show that the differences are exactly these customers, and get a written decision from the business.

**The new procedure.** The limit of 20, the table names and the transaction follow the rules of the platform:

*SQL · Not executed here*

```sql
CREATE OR REPLACE PROCEDURE kirana_prod.gold.award_points()
  LANGUAGE SQL
  SQL SECURITY INVOKER
AS BEGIN
  MERGE INTO kirana_prod.gold.loyalty t
  USING (
    WITH new_events AS (
      SELECT e.* FROM kirana_prod.silver.loyalty_events e
      LEFT ANTI JOIN kirana_prod.gold.loyalty_ledger g ON g.event_id = e.event_id),
    p AS (
      SELECT e.customer_id, e.event_ts, e.event_id,
             CAST((e.amount DIV 100) * IF(e.kind = 'E' AND datediff(e.event_ts, c.signup_ts) <= 30, 2, 1)
                  * IF(e.kind = 'S', -1, 1) AS INT) AS pts
      FROM new_events e JOIN kirana_prod.silver.customers c ON c.customer_id = e.customer_id)
    SELECT p.customer_id,
           aggregate(array_sort(collect_list(struct(event_ts, event_id, pts))),
                     coalesce(first(l.balance), 0), (b, x) -> least(20, b + x.pts)) AS balance
    FROM p LEFT JOIN kirana_prod.gold.loyalty l ON l.customer_id = p.customer_id
    GROUP BY p.customer_id) s
  ON t.customer_id = s.customer_id
  WHEN MATCHED THEN UPDATE SET t.balance = s.balance
  WHEN NOT MATCHED THEN INSERT (customer_id, balance) VALUES (s.customer_id, s.balance);

  INSERT INTO kirana_prod.gold.loyalty_ledger (event_id, booked_at)
  SELECT e.event_id, current_timestamp() FROM kirana_prod.silver.loyalty_events e
  LEFT ANTI JOIN kirana_prod.gold.loyalty_ledger g ON g.event_id = e.event_id;
END;
```

The two statements belong together. If the job fails between them, the next run awards the points twice, which is old error (6) in a new form. There are two ways to close this gap:

- Run both statements in one transaction, with `BEGIN ATOMIC ... END`, if the tables fulfil the conditions in case A8. The transaction also gives both statements the same view of the events table, so an event that arrives between them is not booked without points.
- Store `last_event_ts` and `last_event_id` in the `loyalty` row itself. Then one `MERGE` changes both the balance and the position, and it is atomic without any special feature. This assumes that events never arrive late.

**Does Databricks support cursors?** Yes. SQL scripting has `FOR` loops, and since Databricks Runtime 18.1 also `OPEN`, `FETCH` and `CLOSE`. So a tool can translate the procedure one to one. It would then run one small distributed query for each of 900,000 events, and be slower than SQL Server. Keep loops for control work, such as "for each of 12 schemas, run this maintenance".

**A checklist for other procedures.** `UPDATE ... FROM` with several matching rows picks one row without an error in T-SQL, while `MERGE` stops with an error, so define the winner. `#temp` tables become common table expressions, or temporary tables (Databricks Runtime 18.1 and higher). `@@ROWCOUNT` becomes `GET DIAGNOSTICS` or operation metrics. `GETDATE()` returns the time of the server's zone, while `current_timestamp()` is an instant that is shown in the session's time zone. `DATETIME` rounds to steps of about 3 milliseconds, so equality comparisons with other systems fail.

**Tell it in an interview.** "The cursor existed for a reason: a limit after each event. I replaced it with a fold per customer, tested against an imitation of the old procedure, and the test found an error that had given new customers the balance of a stranger for years."
### D2. From Sqoop, Hive and Oozie to a pipeline

**Situation.** An Oozie coordinator starts each night at 01:00. Sqoop reads changed orders from MySQL into HDFS, a Hive script builds a daily revenue table, and a shell script sends an e-mail. There are 140 workflows like this one. The cluster will be switched off (case C2).

**The legacy code:**

```text
# 1. Sqoop, started by Oozie
sqoop import --connect jdbc:mysql://erp/shop --table orders --target-dir /raw/orders/${DAY} \
  --incremental lastmodified --check-column updated_at --last-value "${LAST_RUN}" \
  --null-string '\\N' --null-non-string '\\N' --fields-terminated-by '\001'

-- 2. Hive script
ADD JAR hdfs:///libs/kirana-udf.jar;
CREATE TEMPORARY FUNCTION norm_city AS 'in.kirana.udf.NormCity';
SET hive.exec.dynamic.partition.mode=nonstrict;

INSERT OVERWRITE TABLE dw.revenue PARTITION (day)
SELECT norm_city(city), SUM(CAST(amount AS DECIMAL(10,2))), COUNT(*),
       DATE_FORMAT(order_ts, 'YYYY-MM-dd') AS day
FROM raw.orders_text WHERE load_day = '${DAY}'
GROUP BY norm_city(city), DATE_FORMAT(order_ts, 'YYYY-MM-dd');
```

**Four errors that nobody has noticed.** Reading for the migration finds them:

1. **Late changes destroy good data.** The script reads only today's changes, and then *overwrites* the partition of each day that appears in them. If one order from last Monday changes, Monday's revenue is replaced by the value of this single order.
2. **`YYYY` is not the year.** In Java's old date patterns, a capital `Y` is the *week-based* year. On the last days of December it gives the next year. `yyyy` is meant.
3. **Bad amounts vanish.** Hive returns `NULL` for a text that is no number, and `SUM` ignores it.
4. **Deletes are invisible.** Sqoop's `lastmodified` mode never sees a row that was deleted.

Errors 2 and 3 behave differently in Spark, which is good news. They become visible:

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F

raw = spark.createDataFrame([(1, "250.00"), (2, "1,250.00"), (3, "\\N"), (4, "90.50")], "order_id INT, amount STRING")
raw.createOrReplaceTempView("orders_text")

def attempt(sql):
    try:
        return spark.sql(sql).first()[0]
    except Exception as e:
        return "ERROR " + str(e).split("]")[0].split("[")[-1]

print("Hive behaviour (try_cast): ", attempt("SELECT sum(try_cast(amount AS DECIMAL(10,2))) FROM orders_text"))
print("Spark 4 default (CAST):    ", attempt("SELECT sum(CAST(amount AS DECIMAL(10,2))) FROM orders_text"))
print("rows that Hive lost:       ", [r[0] for r in spark.sql(
    "SELECT order_id FROM orders_text WHERE amount <> '\\\\N' AND try_cast(amount AS DECIMAL(10,2)) IS NULL").collect()])
print("repaired:                  ", attempt(
    "SELECT sum(CAST(replace(nullif(amount, '\\\\N'), ',', '') AS DECIMAL(10,2))) FROM orders_text"))
print("pattern YYYY:              ", attempt("SELECT date_format(DATE '2026-12-31', 'YYYY-MM-dd')"))
print("pattern yyyy:              ", attempt("SELECT date_format(DATE '2026-12-31', 'yyyy-MM-dd')"))
```

**Output (from an actual run)**

```text
Hive behaviour (try_cast):  340.50
Spark 4 default (CAST):     ERROR CAST_INVALID_INPUT
rows that Hive lost:        [2]
repaired:                   1590.50
pattern YYYY:               ERROR INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_PATTERN_RECOGNITION
pattern yyyy:               2026-12-31
```

A tempting quick solution is to switch off ANSI mode, so that the old scripts run without errors. This keeps error 3 alive. The better rule for a migration: use `try_cast` where the business accepts a missing value, count the failures, and use `CAST` everywhere else.

**The first error deserves a proof,** because it changes the design:

*SQL · Tested on local Spark*

```sql
WITH all_orders AS (SELECT * FROM VALUES (1, '2026-12-14', 400), (2, '2026-12-14', 600), (3, '2026-12-15', 300) AS t(order_id, day, amount)),
todays_changes AS (SELECT * FROM VALUES (2, '2026-12-14', 650), (4, '2026-12-16', 200) AS t(order_id, day, amount)),
current_state AS (
  SELECT a.* FROM all_orders a LEFT ANTI JOIN todays_changes c ON a.order_id = c.order_id UNION ALL SELECT * FROM todays_changes),
old_script AS (                                             -- overwrite each day found in the changes
  SELECT day, SUM(amount) AS revenue FROM todays_changes GROUP BY day
  UNION ALL SELECT day, SUM(amount) FROM all_orders WHERE day NOT IN (SELECT day FROM todays_changes) GROUP BY day),
correct AS (SELECT day, SUM(amount) AS revenue FROM current_state GROUP BY day)
SELECT c.day, o.revenue AS old_script, c.revenue AS correct, IF(o.revenue = c.revenue, '', 'WRONG') AS note
FROM correct c JOIN old_script o ON c.day = o.day ORDER BY c.day;
```

**Output (from an actual run)**

| day | old_script | correct | note |
|---|---|---|---|
| 2026-12-14 | 650 | 1050 | WRONG |
| 2026-12-15 | 300 | 300 |  |
| 2026-12-16 | 200 | 200 |  |

**The new design.** Ingestion keeps the current state of every order. The revenue is derived from this state, not from the changes.

| Old | New | Reason |
|---|---|---|
| Sqoop | Query-based connector in Lakeflow Connect on `updated_at`, or the MySQL CDC route if deletes matter | Managed position, no `${LAST_RUN}` in a file |
| Text files on HDFS | Streaming table in bronze | Typed, with a schema |
| Overwritten partitions | Materialized view on silver | Late changes are included without own logic |
| Java UDF `norm_city` | A SQL function, after reading what it does | Most old UDFs are now one built-in expression |
| Oozie coordinator | Lakeflow Job with a schedule | Repair, lineage, alerts |
| Mail script | Job notifications | Nothing to maintain |

*SQL · Not executed here*

```sql
-- silver: current state of each order; bronze.orders_changes is written by the connector
CREATE OR REFRESH STREAMING TABLE silver.orders (
  CONSTRAINT amount_is_number EXPECT (amount IS NOT NULL));              -- counts what Hive lost silently

CREATE FLOW orders_cdc AS AUTO CDC INTO silver.orders
FROM (SELECT order_id, lower(trim(city)) AS city, order_ts, updated_at,
             try_cast(replace(amount, ',', '') AS DECIMAL(10,2)) AS amount
      FROM STREAM(bronze.orders_changes))
KEYS (order_id) SEQUENCE BY updated_at STORED AS SCD TYPE 1;

-- gold: always calculated from the complete state
CREATE OR REFRESH MATERIALIZED VIEW gold.revenue AS
SELECT city, SUM(amount) AS revenue, COUNT(*) AS orders, CAST(order_ts AS DATE) AS day
FROM silver.orders GROUP BY city, CAST(order_ts AS DATE);
```

*YAML · Not executed here*

```yaml
resources:
  jobs:
    nightly_revenue:
      name: nightly-revenue
      schedule: {quartz_cron_expression: "0 0 1 * * ?", timezone_id: Asia/Kolkata}
      max_concurrent_runs: 1
      email_notifications: {on_failure: [data-oncall@example.com]}
      tasks:
        - task_key: refresh
          pipeline_task: {pipeline_id: "${resources.pipelines.revenue.id}"}
```

**The parallel run will show differences, and that is planned.** Days with late changes differ because of error 1. Days with bad amounts differ because of error 3. The last days of December differ because of error 2. Prepare a table *before* the first comparison: which difference is expected, on which days, and why. Every difference outside this table is a fault in the new code.

**Old Spark code in the same estate.** Some of the 140 workflows call Spark 2 programs with RDDs, started by `spark-submit`. Two facts decide the plan. The *Spark Submit* task type is deprecated, and Databricks Runtime 17.3 and higher do not support it. RDD operations do not work on serverless compute.

| Old | New |
|---|---|
| `sc.textFile(...).map(parse)` | `spark.read.text` or `read_files` with built-in functions |
| `rdd.groupByKey().mapValues(f)` | `groupBy().agg(...)`, or `applyInPandas` for special logic |
| `rdd.mapPartitions(open_connection)` | `mapInPandas` with one connection per partition |
| Accumulators as counters | `df.observe(...)` or expectations |
| `HiveContext`, `SQLContext` | `spark` |
| `spark-submit --class` | JAR task, or Python wheel task |

**How to handle 140 workflows.** Sort them by pattern, not by department. In this estate, 95 follow the same form: import, one aggregation, export. Build one template with parameters for them, and migrate them in weeks. 30 are not used any more. The remaining 15 contain special logic, and they need 80% of the time. Say this distribution in the interview, because it shows where a project plan goes wrong.

**Tell it in an interview.** "I found that the nightly script replaced the revenue of a past day whenever one old order changed. A one-to-one conversion would have moved this error to a more expensive platform."

### D3. From an Informatica mapping to PySpark

**Situation.** A retail subsidiary runs 600 Informatica PowerCenter mappings. The licence ends in ten months. A typical mapping loads orders, cleans them, adds store data, routes them to three targets and updates a warehouse table.

**The legacy mapping**, as shown in the Designer:

```text
SQ_ORDERS ---> EXP_CLEAN ---> LKP_STORE ---> RTR_ORDERS --+--> big orders      -> T_BIG_ORDERS
(Source        (Expression)   (Lookup on     (Router)     +--> cancelled       -> T_CANCELLED
 Qualifier,                    STORES)                    +--> default group   -> UPD -> T_ORDERS
 ORDER BY
 store_id, order_ts)

EXP_CLEAN   v_gap        = IIF(store_id = v_prev_store, DATE_DIFF(order_ts, v_prev_ts, 'MI'), NULL)
            v_prev_store = store_id
            v_prev_ts    = order_ts
            o_city       = LTRIM(RTRIM(UPPER(city)))
LKP_STORE   condition: STORES.city = o_city     on multiple matches: use first value
RTR_ORDERS  big orders: amount >= 1000          cancelled: status = 'CANCELLED'
UPD         IIF(ISNULL(existing_order_id), DD_INSERT, DD_UPDATE)
SEQ_ORDERS  generates order_key
```

**What each object means, and where the trap is:**

| Object | On Databricks | Trap |
|---|---|---|
| Source Qualifier with `ORDER BY` | `spark.table(...)` | Order does not survive a shuffle. State it where it is needed |
| **Variable port** (`v_prev_store`) | `lag()` over a window | The mapping remembers the previous *row*. In Spark there is no previous row without partition and order |
| **Lookup, first value** | Left join with a lookup table that has unique keys | A normal join returns all matches and multiplies rows |
| **Router** | One `filter` per target | A row that fulfils two conditions goes to **both** groups. `when().otherwise()` sends it only to the first |
| Default group | Rows for which no condition is true | With a null amount, `NOT (amount >= 1000)` is null, so a simple negation loses the row |
| Update Strategy | `MERGE` | Rows with `DD_REJECT` go to a reject file. Write them to a quarantine table |
| Sequence Generator | Identity column, or a hash of the business key | Identity gives new numbers after a full reload. A hash stays the same |
| Decimal ports | `DECIMAL(p,s)` | Without the session option *high precision*, ports with more than 15 digits are calculated as double. Old totals may contain rounding errors |

The Router and precision rows follow Informatica's documentation. The other settings, above all the policy for several matches, are options of each mapping. Read them from the exported XML and do not assume the default.

**The new code** consists of small functions, so that each trap has its own test:

*PySpark · Tested on local Spark*

```python
from datetime import datetime as dt
from pyspark.sql import functions as F, Window

def clean(orders):
    w = Window.partitionBy("store_id").orderBy("order_ts", "order_id")
    return (orders.withColumn("city", F.upper(F.trim("city")))
                  .withColumn("gap_min", ((F.unix_timestamp("order_ts") - F.unix_timestamp(F.lag("order_ts").over(w))) / 60).cast("int")))

def first_match(lookup, key, order_by):
    w = Window.partitionBy(key).orderBy(order_by)
    return lookup.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")

RULES = {"big": F.col("amount") >= 1000, "cancelled": F.col("status") == "CANCELLED"}

def route(df):
    is_true = {name: F.coalesce(rule, F.lit(False)) for name, rule in RULES.items()}     # null counts as "not true"
    out = {name: df.where(cond) for name, cond in is_true.items()}
    none_true = F.lit(True)
    for cond in is_true.values():
        none_true = none_true & ~cond
    out["default"] = df.where(none_true)
    return out

orders = spark.createDataFrame([
    (1, 1, " Mumbai", 1200, "OK", dt(2026, 12, 1, 9, 0)), (2, 1, "mumbai ", 300, "OK", dt(2026, 12, 1, 9, 25)),
    (3, 2, "Delhi", 1500, "CANCELLED", dt(2026, 12, 1, 9, 5)), (4, 2, "Delhi", None, "OK", dt(2026, 12, 1, 9, 45))],
    "order_id INT, store_id INT, city STRING, amount INT, status STRING, order_ts TIMESTAMP")
stores = spark.createDataFrame([("MUMBAI", 10, "West"), ("MUMBAI", 11, "West-2"), ("DELHI", 20, "North")], "city STRING, lookup_id INT, zone STRING")

cleaned = clean(orders)
print("gaps:", {r.order_id: r.gap_min for r in cleaned.collect()})
print("rows after plain join:", cleaned.join(stores, "city", "left").count(), "| with first match:",
      cleaned.join(first_match(stores, "city", "lookup_id"), "city", "left").count())
groups = route(cleaned)
print("routed:", {name: sorted(r.order_id for r in df.collect()) for name, df in groups.items()})
print("naive default group:", [r.order_id for r in cleaned.where("NOT (amount >= 1000) AND NOT (status = 'CANCELLED')").collect()])
assert sorted(r.order_id for r in groups["default"].collect()) == [2, 4]
```

**Output (from an actual run)**

```text
gaps: {1: None, 2: 25, 3: None, 4: 40}
rows after plain join: 6 | with first match: 4
routed: {'big': [1, 3], 'cancelled': [3], 'default': [2, 4]}
naive default group: [2]
```

Order 3 is large *and* cancelled, and it arrives in both groups, as in the Router. Order 4 has no amount. It reaches the default group here, but the naive filter loses it.

**The load.** The three targets are three writes. If they must change together, see case A8.

*SQL · Not executed here*

```sql
MERGE INTO sub_prod.silver.orders t
USING default_group s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

**An equivalence test for each mapping.** Take one day of real input. Store the output of the old mapping in files. Run the new code on the same input. Compare with the key-based function in Day 25. When 600 mappings must be moved, this test has to be a *program with parameters* (mapping, input, output, key, tolerances), not a manual task.

**What about converting automatically?** PowerCenter mappings can be exported as XML. Genie Migrate can read these files and create notebooks (Beta). The documentation itself tells you to compare joins, filters, router groups, lookups, update logic and parameters with the original. The table above is a review list for exactly this work.

**Redesign or rebuild?** A mapping often exists because one tool could only do one thing at a time. Five mappings that write into each other's staging tables may be one query today. A practical rule: convert one to one where the logic is trivial and the deadline is near. Redesign where the same tables are read by many mappings. Never do both for one mapping in the same step, because then no comparison is possible.

**Tell it in an interview.** "I translated the behaviour, not the boxes. The three places where Informatica and Spark differ silently are row memory, lookups with several matches, and routers with overlapping conditions. Each has a test."
## E. Architecture decisions and how to reason about them

System design rounds (Days 26 and 27) ask you to draw a complete system. This section trains something smaller and more frequent: *one* decision, defended against questions. Interviewers rarely care which option you choose. They listen for four things:

1. **The requirement that decides.** "We chose X because requirement Y excludes the alternatives."
2. **The price.** Each option has one. If you cannot name the disadvantage of your own choice, you have not finished.
3. **A number.** A rough one with a stated assumption is better than an adjective.
4. **The turning point.** "I would decide differently if ..."

A reusable sentence: *"Given [requirement], I choose [option]. We pay with [disadvantage]. I accept this because [reason]. I would change it if [condition]."*

### E1. Declarative pipelines, own PySpark jobs, or dbt?

**Context.** 12 engineers, 180 tables, sources by CDC and files, freshness between 15 minutes and one day. Seven engineers write mainly SQL, and five write Python. The company wants one standard.

| Criterion | Lakeflow pipelines | PySpark in Lakeflow Jobs | dbt on a SQL warehouse |
|---|---|---|---|
| CDC with late events | `AUTO CDC` | Own merge code (see incident A6) | Snapshots or own models. Not made for event order |
| Streaming | Built in | Full control | Not its purpose |
| Data quality | Expectations with metrics | Own framework | Tests, normally after the load |
| Unusual logic | Limited by the framework | Everything | SQL only in practice |
| Leaving the platform | Based on open source Spark Declarative Pipelines, but `AUTO CDC` behaviour and operation are Databricks-specific | Best | Good. Models run on other warehouses with changes in the dialect |
| Work for operation | Low | High | Medium |

**Decision.** Pipelines for bronze and silver, where CDC, late data and quality matter. For gold, SQL in the same pipelines as materialized views. PySpark jobs only for listed exceptions, such as calls to external APIs. No dbt, because the team has no dbt models today.

**The price.** Two ways of working exist, although a single standard was asked for. Some errors are harder to debug, because the framework decides the execution. Changes to stateful tables can need a full refresh.

**When I would decide differently.** If 100 dbt models already existed, I would keep dbt for gold and use pipelines for ingestion only. If a second cloud platform were a real plan with a date, I would weigh open source more.

**The follow-up is predictable: "Isn't this vendor lock-in?"** A good answer separates data, logic and operation. The data is in open formats, so it is not locked in. The logic is SQL and Python, with some special functions. The operation is locked in, and we pay for that because five people would otherwise maintain a framework.

### E2. Streaming, or a batch every five minutes?

**Context.** Operations asks for "real-time" delivery data. The current pipeline is hourly. The stream processes about 2 GB per hour.

**First, find the real requirement.** Ask what someone *does* with the number. A regional manager moves riders between stores. This decision takes about 10 minutes. Data that is 5 minutes old is sufficient.

**Then compare the cost of being ready.** The work is the same, but an always-on stream pays for waiting:

*Python · Tested*

```python
def busy_minutes_per_day(runs_per_day, start_min, work_min):
    return runs_per_day * (start_min + work_min)

work_per_hour = 4.0                       # assumption: minutes of processing for one hour of data
always_on = 24 * 60
every_5 = busy_minutes_per_day(288, 0.5, work_per_hour / 12)      # assumption: 0.5 min start on warm serverless compute
every_15 = busy_minutes_per_day(96, 0.5, work_per_hour / 4)
hourly = busy_minutes_per_day(24, 0.5, work_per_hour)
for name, m in [("always on", always_on), ("every 5 min", every_5), ("every 15 min", every_15), ("hourly", hourly)]:
    print(f"{name:13} {m:6.0f} compute minutes per day   {m / hourly:5.1f} x hourly")
```

**Output (from an actual run)**

```text
always on       1440 compute minutes per day    13.3 x hourly
every 5 min      240 compute minutes per day     2.2 x hourly
every 15 min     144 compute minutes per day     1.3 x hourly
hourly           108 compute minutes per day     1.0 x hourly
```

**Decision.** The same Structured Streaming code, with `trigger(availableNow=True)`, started by a job every five minutes. State, checkpoint and exactly-once behaviour are the same as in an always-on stream. If the requirement changes to 10 seconds, only the trigger changes, not the code.

**The price.** Latency is 5 to 7 minutes. Start times vary. If serverless standard mode is used, a start can take 4 to 6 minutes, so this case needs the performance-optimised mode, which costs more. This detail can reverse the calculation. Calculate it with your own price.

**When I would decide differently.** Fraud checks before a payment is confirmed need an answer in less than a second. That is real-time mode, or a service outside Spark. The deciding question is whether an *automatic action* waits for the data, or a *person*.

### E3. How many workspaces and catalogs?

**Context.** A group with four business domains, three environments, 250 users. Finance data is under audit. One proposal wants 12 workspaces, another wants one.

**Separate two things that are often mixed.** Unity Catalog separates *data*: who can see what. A workspace separates *work*: compute, jobs, network settings, limits and blast radius. Data can be isolated without any additional workspace.

| Question | Decided by |
|---|---|
| Who may read finance tables? | Catalog and schema grants, policies |
| Can a test job slow down production? | Separate workspace |
| Must the data of one unit stay in its own storage account? | Managed location per catalog |
| May production data be read from development? | Workspace binding of the catalog |
| Different network rules or regions? | Separate workspace |

**Decision.** Five workspaces: development, test and production for all domains, plus a production workspace for finance with stricter network rules, and one for ad hoc analysis. Catalogs by environment and domain, such as `prod_sales` and `prod_finance`, each with its own managed location. Production catalogs are bound to production workspaces and are read-only in analysis.

**The price.** Four domains share one production workspace. A mistake in the administration of this workspace affects all of them. Job limits are shared too.

**Why not 12?** Each workspace needs network, private endpoints, policies, monitoring and upgrades. With infrastructure as code the creation is cheap, but the operation is not. Twelve half-empty workspaces also tempt people to copy data between them.

**When I would decide differently.** If a domain gets its own platform team, or will be sold as a company, it gets its own workspaces now.

### E4. Where does the customer app read the order status?

**Context.** The app shows the live status of an order: 3,000 requests per second at peak, answer below 50 ms, data at most 10 seconds old. The status is calculated in Databricks.

| Option | Assessment |
|---|---|
| SQL warehouse on the Delta table | Made for large scans. With 3,000 small queries per second, you pay for a very large warehouse and still miss 50 ms |
| Cache in the app over the warehouse | Saves queries only if the same order is read often. Most orders are read by one customer |
| **Lakebase** (managed Postgres) with a synced table | Key lookup by index. Sync from Delta is managed. Continuous sync has a minimum interval of 15 seconds |
| Stream writes directly to an operational database | Latency of a few seconds. Own code for errors and repeats |
| The order service answers itself | It already knows the status, because it creates it |

**Look at the requirement again.** The synced table looks ideal, and its documented minimum interval of 15 seconds breaks the limit of 10. This is a typical trap in such questions: the elegant option fails on one number.

**Decision.** The status that customers see comes from the **order service**, which owns it. The lakehouse supplies what only it can calculate: the predicted time of arrival. The stream writes this value to an operational store by key. The app reads both.

**The price.** Two sources for one screen, and the order service gets more load. In return, the customer's screen does not depend on an analytics platform. A pipeline upgrade must not make the app fail.

**When I would decide differently.** If 30 seconds were acceptable, I would take Lakebase with continuous sync, because it saves own code.

**The sentence to remember.** "Before I choose a database, I ask which system *owns* this fact."

### E5. Copy the ERP, or query it where it is?

**Context.** The group's ERP runs on SQL Server with 200 GB. Reports need about 40 of its tables. Someone proposes Lakehouse Federation, because "then we need no pipelines".

**What federation does.** Unity Catalog shows the external tables, and a query is sent to the source by JDBC, with filters pushed down where possible. The data is always current, and nothing is stored twice.

**Test the idea with four questions:**

1. *How often is the same data read?* A dashboard with 50 users reads the same rows 50 times from the ERP.
2. *What happens to the source?* Month-end is the time with the most reports and the most bookings.
3. *Is history needed?* The ERP overwrites values. Federation shows only today.
4. *How large are the joins?* A join of 60 million ERP rows with a Delta table moves many rows through JDBC.

**Decision.** Ingest the 12 large and frequently used tables with Lakeflow Connect. Use federation for 28 small reference tables and for one-time analysis. Put views in front of both, so that a table can change from federated to ingested without a change in any report.

**The price.** Two mechanisms, and ingested tables are some minutes old. Finance must know which report is live and which is not.

**When I would decide differently.** For a proof of concept, or a system that will be switched off in six months, use only federation. Pipelines are not worth it for that time.

### E6. Keep history: type 2, snapshots or the change feed?

**Context.** An auditor asks: "What was the credit limit of customer 4711 on 3 March, and who changed it?" 8 million customers, about 20,000 changes per day, seven years of retention.

| Option | Size after 7 years (rows) | "Value on a date" | "Who changed it" | Weakness |
|---|---|---|---|---|
| Daily snapshot of the full table | 8 million × 2,555 days = 20 billion | Simple filter | No | Misses changes within a day |
| SCD type 2 | 8 million + 51 million | Join on a period | If the source delivers it as a column | Overlaps, see incident A6 |
| Raw change log, append only | 51 million + start | Must be calculated | Yes | Slow for reports |
| Delta time travel | - | Yes | In the table history, by job and not by person | Not made for years. `VACUUM` and log retention remove it |

**Decision.** Keep the raw change log as the legal record, append-only, with the user from the source. Build the type 2 table from it with `AUTO CDC`, for reports. If the type 2 table is ever wrong, it can be built again from the log. That is the important property.

**The price.** Two tables for one fact. The log contains personal data, so it needs its own rules for deletion, and these rules can conflict with the retention duty. Legal must decide this conflict, and the decision must be written down.

**Why not time travel?** It is a tool for operation: repair, audit of the last days, comparison. If someone lowers the retention to save storage, the audit evidence is gone. A legal duty must not depend on a maintenance setting.

**When I would decide differently.** For 5,000 rows, take the daily snapshot. 13 million rows after seven years are nothing, and everyone understands the table.

### E7. Serverless or classic compute in a regulated company?

**Context.** An insurance company. Rule from security: no data path over the public internet, and all outgoing connections must be known. The platform team has three people. Night jobs take five hours in total, and 150 analysts work during the day.

**The first reaction is often "serverless is not allowed".** Check the rule itself, not the feeling:

| Requirement | Classic compute in your network | Serverless |
|---|---|---|
| Private access to storage | Private endpoints in your virtual network | Private endpoints through a network connectivity configuration (Day 17) |
| Control of outgoing traffic | Your firewall | Serverless egress control with network policies |
| Where do machines run? | In your subscription | In the provider's account, isolated per workspace |
| Own agents on machines | Init scripts | Not possible |
| Idle cost and start time | Yours | Provider's |
| Upgrades, sizes, capacity | Three people | Provider |

The open point is the third line. It is not technical. The company's risk department must accept that data is processed outside the company's subscription.

**Decision.** Serverless SQL warehouses for the analysts, because start time and idle cost matter most there. Classic job compute for night jobs with special libraries. New jobs start on serverless, and an exception needs a reason. Before that, the risk department gets a one-page description of the data path and signs it.

**The price.** Two network configurations must be maintained and tested. Some sources need a private endpoint for each world.

**When I would decide differently.** If the regulator demanded processing in the company's own subscription, everything would be classic, and I would ask for two more people in the platform team. Naming that cost is part of the design.

### E8. When is Databricks the wrong answer?

**Context.** A company with 60 employees. 50 GB of data in PostgreSQL, eight dashboards, one data analyst. The new CTO has used Databricks before and wants it here.

This question tests honesty. A specialist who recommends the own tool in each case is a risk.

**Reasoning.** 50 GB fits on one machine. PostgreSQL with a read replica, some materialized views and a BI tool can serve eight dashboards. The bottleneck of this company is one analyst, not compute. A platform needs identity, network, cost control and somebody who does this work.

**Decision.** Use a read replica and a simple orchestrator now. Write down three signals for a later change: data above about 1 TB, or a need to join events with orders; more than five people who build pipelines; machine learning or strict access rules across teams.

**The price.** A migration in perhaps two years. Make it cheap today: keep transformations as SQL in Git, use clear layers, and export raw data to open files in ADLS.

**When I would decide differently.** If the company already pays for a Databricks platform in its group, a small workspace with serverless compute costs little, and the operation exists. Then the decision is reversed, although the data is the same size.

**Tell it in an interview.** If asked "Why Databricks and not Snowflake, Fabric or BigQuery?", do not attack the others. Name what decides: where the data and the skills are today, how much Python, streaming and machine learning is needed beside SQL, which formats must be open, and which contracts exist. Then say which of these would turn your decision around.

### Write the decision down: a complete example

An *architecture decision record* (ADR) is one page. It saves the reasoning for people who come later. This is decision E4 as an ADR:

```text
ADR-014: Order status in the customer app comes from the order service
Date: 2026-12-10      Status: accepted      Owner: platform architecture

Context
  App needs the status in < 50 ms at 3,000 requests/s (measured peak: 2,750). Age at most 10 s.
Decision
  1. Status is read from the order service (owner of the fact).
  2. Predicted arrival is written by the streaming job to the operational store, key = order_id.
Alternatives
  SQL warehouse:            not made for this number of small queries; latency target missed.
  Lakebase, synced table:   minimum interval 15 s (documentation, December 2026) > 10 s.
Consequences
  + App works while the data platform is under maintenance.
  - Order service needs capacity for reads: +2 instances (assumption, load test by 15 January).
  - App must handle a missing prediction: show the standard time.
Review when
  Accepted age becomes 30 s or more, or the minimum interval of the sync falls below 10 s.
```

Bring one real ADR of your own to the interview, without confidential data. Few candidates can show written decisions, and it moves the conversation to your strongest ground.

## Practice plan for this part

| Day | Read | Then do |
|---|---|---|
| 21 | A1, A2 | Tell A2 aloud in three minutes, without notes |
| 22 | A3, A6 | Write the null-share and overlap checks for your capstone |
| 23 | A10, A5 | Check your own bundle: could a laptop overwrite production? |
| 24 | A7, A8, B7 | Calculate Little's law for a dashboard that you know |
| 25 | C1 to C4 | Draw the time line of C1 from memory |
| 26 | A4, A9, B1 to B4 | Explain one plan aloud, operator by operator |
| 27 | B5 to B9 | For each case: name the trap, not the remedy |
| 28 | E1 to E4 | Write one ADR about a decision from your own career |
| 29 | D1 to D3 | Read a procedure of your company and find three semantic traps |
| 30 | E5 to E8 | Answer "When would you decide differently?" for each |

**Sources:** [Transactions](https://learn.microsoft.com/en-us/azure/databricks/transactions/), [Catalog commits](https://learn.microsoft.com/en-us/azure/databricks/tables/features/catalog-commits), [Stored procedures](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-procedure), [SQL scripting](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-scripting), [Genie Migrate](https://learn.microsoft.com/en-us/azure/databricks/migration/genie-migrate/), [Convert to managed tables](https://learn.microsoft.com/en-us/azure/databricks/tables/convert-to-managed), [Convert to liquid clustering](https://learn.microsoft.com/en-us/azure/databricks/tables/convert-to-liquid-clustering), [Clone Parquet and Iceberg](https://learn.microsoft.com/en-us/azure/databricks/ingestion/data-migration/clone-parquet), [Query-based connectors](https://learn.microsoft.com/en-us/azure/databricks/ingestion/lakeflow-connect/query-based-overview), [Streaming checkpoints](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/checkpoints), [Rewind](https://learn.microsoft.com/en-us/azure/databricks/ldp/rewind), [Range join](https://learn.microsoft.com/en-us/azure/databricks/optimizations/range-join), [Warehouse sizing](https://learn.microsoft.com/en-us/azure/databricks/compute/sql-warehouse/warehouse-behavior), [Spark Submit deprecation](https://learn.microsoft.com/en-us/azure/databricks/jobs/tasks/spark-submit), [Synced tables](https://learn.microsoft.com/en-us/azure/databricks/oltp/projects/sync-tables), [Event Hubs quotas](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-quotas), [Azure Data Box](https://learn.microsoft.com/en-us/azure/databox/data-box-overview), [T-SQL DATEDIFF](https://learn.microsoft.com/en-us/sql/t-sql/functions/datediff-transact-sql), [Informatica Router groups](https://docs.informatica.com/data-integration/powercenter/10-5-6/transformation-guide/router-transformation/working-with-groups/using-group-filter-conditions.html), [Informatica decimal and double](https://docs.informatica.com/data-integration/powercenter/10-4-1/designer-guide/datatype-reference/transformation-data-types/decimal-and-double-data-types/decimal-and-double-values-in-calculations.html).
