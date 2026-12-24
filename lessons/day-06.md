# Day 6: Performance engineering

**Time:** 6 hours. Block 1: lesson and example. Block 2: lab (2 h) and drills (SQL 11–12, Python 11–12)

## Outcomes

You can diagnose a slow job from evidence, fix skew, spill and small files, choose a table layout, and explain which old tuning habits no longer apply.

## Why it matters

"Tell me about a job you optimised" is asked in almost every senior loop. Interviewers listen for method: measure, form a hypothesis, change one thing, measure again. A list of Spark settings is a weak answer.

## Lesson

### The diagnostic method

Work in this order. Most time is wasted by starting at step 4.

1. **Is it the query or the wait?** Check for queueing, cluster startup, or a driver doing nothing.
2. **Which stage takes the time?** Find the longest stage, not the longest job name.
3. **What limits that stage?** Look at the task distribution.

| Evidence in the longest stage | Diagnosis | Go to |
|---|---|---|
| Max task time is many times the median | Skew | Skew |
| Spill (memory and disk) is greater than zero | Partitions too big for memory | Spill |
| Huge input, few rows out of the scan | Poor pruning | Data skipping |
| Tens of thousands of tiny tasks or files | Small files | File sizes |
| Large shuffle read and write | Too much data moved | Joins |
| High time in Python evaluation | UDF | Day 4 |
| One task only | Unsplittable file, global window, `coalesce(1)` | Day 3 |
| Gaps between jobs | Driver work: listing files, Python loops, `collect` | Driver |

4. **Change one thing**, then compare the same metric.

On classic compute use the **Spark UI**. On serverless and SQL warehouses use the **query profile**, which shows time, rows, memory, bytes read, and files read and pruned per operator.

### Data skipping: the biggest lever

Delta stores minimum and maximum values, null count and row count per file. For `WHERE order_id = 500`, any file whose range excludes 500 is never opened. By default statistics cover the **first 32 columns**. On Unity Catalog managed tables, predictive optimisation can also collect them for other columns used in filters.

Skipping only works if similar values are **stored together**. This experiment shows it:

*Python · Tested*

```python
import random
random.seed(7)
rows = [random.randrange(1_000_000) for _ in range(100_000)]
def files(values, per_file=1000):
    chunks = [values[i:i + per_file] for i in range(0, len(values), per_file)]
    return [(min(c), max(c)) for c in chunks]
def files_read(stats, lo, hi): return sum(1 for a, b in stats if b >= lo and a <= hi)

random_layout, clustered = files(rows), files(sorted(rows))
print("files in table                 :", len(random_layout))
print("random layout, files opened    :", files_read(random_layout, 500_000, 505_000))
print("clustered layout, files opened :", files_read(clustered, 500_000, 505_000))
```

**Output (from an actual run)**

```text
files in table                 : 100
random layout, files opened    : 100
clustered layout, files opened : 1
```

Both layouts have the same data, the same statistics and the same query. Only the order of rows differs.

### Table layout: partitioning, Z-order, liquid clustering

| | Partitioning | Z-ordering | Liquid clustering |
|---|---|---|---|
| Mechanism | Directory per value | Interleaves values during `OPTIMIZE` | Clusters incrementally by keys, using table metadata |
| Keys | Low cardinality only | Any with statistics | Up to four; high cardinality is fine |
| Changing keys | Rewrite the table | Rewrite | `ALTER TABLE`; new data uses the new keys |
| Incremental | Yes | Rewrites repeatedly | Yes |
| Row-level concurrency | Not available | Available on unpartitioned tables | Yes |
| Status | Legacy choice, still valid in some cases | Superseded | **Recommended for all new tables** |

*SQL · Not executed here*

```sql
CREATE TABLE silver.orders (...) CLUSTER BY (store_id, order_ts);
CREATE TABLE silver.events (...) CLUSTER BY AUTO;        -- Databricks picks keys from the workload
ALTER TABLE silver.orders CLUSTER BY (customer_id);      -- affects new writes and later OPTIMIZE runs
OPTIMIZE silver.orders FULL;                             -- recluster existing data
```

**Choosing keys.** Use the columns most common in filters. Skip one of two highly correlated columns. For tables under about 10 TB, fewer keys usually work better: the documentation notes that filtering on one column performs worse with four keys than with two.

**Over-partitioning** is the classic mistake. A 200 GB table partitioned by `customer_id` with 5 million customers becomes 5 million folders of tiny files. When you do partition, aim for partitions of at least 1 GB. Partitioning can still make sense for very large tables with strict date-based deletion, or for external readers that depend on directories.

**Converting.** Clustering cannot be enabled on a partitioned table by a plain `CLUSTER BY`. On Runtime 18.1 and above, `ALTER TABLE ... REPLACE PARTITIONED BY WITH CLUSTER BY` performs the conversion. On older versions, create a new table with `CREATE TABLE ... CLUSTER BY ... AS SELECT`.

### File sizes

Small files hurt because each file costs an open request, a metadata entry and a task. Very large files hurt because skipping is coarse and updates rewrite more.

On **Unity Catalog managed tables**, do not tune file sizes by hand. Databricks sizes files automatically, and **predictive optimisation** runs `OPTIMIZE`, `VACUUM` and `ANALYZE` in the background on serverless compute. It is on by default and works only on managed tables. For external tables, use optimised writes, auto compaction and a scheduled `OPTIMIZE`.

### Skew

Skew means that one key has far more rows than others, so one task does most of the work. In KiranaKart, store 1 holds 20% of orders.

**Detect it:** compare the maximum with the median task duration, or count rows per key.

**Fix it, in this order:**

1. **Filter junk keys.** `NULL`, `0`, `-1` and `'UNKNOWN'` are the commonest hot keys. NULL never matches in an inner join, yet NULL rows can still be shuffled to a single partition. Remove them.
2. **Broadcast** the smaller side. Without a shuffle there is no skewed partition.
3. **Rely on AQE** skew join. It splits a partition that is both larger than a multiple of the median and larger than an absolute threshold. Check that it triggered: the plan shows a skewed join marker.
4. **Aggregate first**, so that each key has one row before the join.
5. **Salt** the key by hand when AQE cannot help, for example in a skewed aggregation with `collect_list` or a non-equi join.

Salting splits a hot key into N artificial keys on the large side, and copies the matching rows N times on the small side:

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
SALT = 8
big = spark.range(100_000).select(F.when(F.col("id") % 10 < 8, 1).otherwise(F.col("id") % 100).alias("store_id"),
                                  F.lit(1).alias("amt"))
small = spark.range(100).select(F.col("id").alias("store_id"), F.concat(F.lit("S"), "id").alias("name"))

salted_big   = big.withColumn("salt", F.pmod(F.xxhash64(F.monotonically_increasing_id()), F.lit(SALT)))
salted_small = small.withColumn("salt", F.explode(F.array(*[F.lit(i) for i in range(SALT)])))

plain  = big.join(small, "store_id")
salted = salted_big.join(salted_small, ["store_id", "salt"]).drop("salt")
assert plain.count() == salted.count() == 100_000            # same answer
biggest = lambda df, *k: df.groupBy(*k).count().agg(F.max("count")).first()[0]
print("largest key group, plain :", biggest(big, "store_id"))
print("largest key group, salted:", biggest(salted_big, "store_id", "salt"))
```

**Output (from an actual run)**

```text
largest key group, plain : 80000
largest key group, salted: 10149
```

Salt only the hot keys in production. Salting everything multiplies the small side for no benefit.

### Spill

Spill means a task's data did not fit in execution memory. Fix it in this order: reduce the data (columns, filters), fix skew, increase the number of shuffle partitions so each is smaller, and only then choose memory-optimised VMs.

### Caching

| Cache | What it stores | Controlled by |
|---|---|---|
| Disk cache | Copies of remote Parquet data on local SSD | Automatic on supported VMs; invalidates itself when files change |
| Spark cache (`df.cache()`) | A computed DataFrame in memory or disk | You; must be released with `unpersist()` |
| Query result cache | Results of identical queries on SQL warehouses | Automatic; invalidated when data changes |

Use `df.cache()` only when a computed result is reused several times. Caching a raw table read is usually pointless, because the disk cache already does it and `cache()` takes memory away from joins. On serverless notebooks and jobs, DataFrame caching is a Public Preview that needs environment version 5 or above; without it, write a temporary table when reuse matters.

### Join and aggregation tuning

- Filter and select columns before joining.
- Broadcast tables that fit in memory; keep statistics current so the optimiser can decide.
- Join large tables on integers instead of long strings where you control the design.
- Declare primary and foreign keys with `RELY` when they are truly unique. The optimiser can then remove unneeded joins. They are **not enforced**, so a false promise gives wrong results.
- Replace exact `COUNT(DISTINCT)` with an approximate version where acceptable.

### What not to do any more

| Old habit | Current guidance |
|---|---|
| Tune `spark.sql.shuffle.partitions` for every job | AQE, or `auto` on Databricks |
| Nightly `OPTIMIZE ZORDER` jobs | Liquid clustering and predictive optimisation |
| Partition every table by date | Cluster by date and other filter columns |
| `repartition(n)` before each write | Optimised writes |
| Bloom filter indexes | Deprecated; use clustering, or search optimisation on managed tables |
| Cache every DataFrame | Disk cache |

## Learn by example

**Problem.** A KiranaKart job that builds a 90-day store report takes 2 hours 40 minutes on 16 workers. The team asked for 32 workers.

**Investigation.** One stage takes 2 hours 10 minutes. Median task time is 25 seconds, and the maximum is 2 hours 8 minutes. The scan reads all 3 years of data, and spill is 400 GB, nearly all in one task.

**Naive solution.** 32 workers. The slowest task runs on one core, so the runtime stays near 2 hours 10 minutes and the cost nearly doubles.

**Improved solution, one change at a time:**

| Change | Evidence it targeted | Expected effect |
|---|---|---|
| Replace `date_format(order_ts,'yyyy-MM') IN (...)` with a range on `order_ts` | Scan read all files | About 90 of 1,095 days read |
| Cluster the table by `(order_ts, store_id)` | Files had overlapping date ranges | Pruning becomes effective |
| Broadcast `stores` (400 rows), which had been sort-merge joined because its statistics were missing | Shuffle on a skewed key | No shuffle, so no skewed partition |
| Run `ANALYZE TABLE stores COMPUTE STATISTICS` | Missing statistics | The optimiser chooses broadcast by itself |

Then reduce the cluster, because the job no longer needs 16 workers. In an interview, finish with the measured result, how you verified that the numbers still matched, and what you did to stop it recurring.

## Lab: create and fix a slow query

Use `orders_big` from Part 0 (5 to 50 million rows).

1. Create two copies:

*SQL · Not executed here*

```sql
CREATE OR REPLACE TABLE practice.o_plain AS SELECT * FROM practice.orders_big;
CREATE OR REPLACE TABLE practice.o_clust CLUSTER BY (order_ts, store_id) AS SELECT * FROM practice.orders_big;
OPTIMIZE practice.o_clust;
```

2. Run the same one-day filter on both. In the query profile, record files read, files pruned, bytes read and duration.
3. Rewrite the filter with `date_format()` around the column. Compare files pruned.
4. Force a skewed sort-merge join: join `orders_big` to `stores` with `/*+ MERGE(s) */`, then with `/*+ BROADCAST(s) */`. Compare shuffle bytes.
5. **Check:** write one sentence per experiment in the form "X fell from A to B because C". These sentences are your interview material.
6. **Clean up:** drop both copies.

## Decision table

| Table | Layout |
|---|---|
| New managed table, access patterns unknown | `CLUSTER BY AUTO` |
| New table, clear filters | `CLUSTER BY` one or two filter columns |
| Under about 1 GB | Leave it unclustered |
| Over 10 TB, always filtered by date, deleted by month | Clustering first; partitioning by month is defensible |
| Streaming target with many concurrent merges | Clustering with deletion vectors, no partitions |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Clustered table, no improvement | Existing data never clustered, or filter column is not a key | `OPTIMIZE ... FULL`; check the keys |
| Statistics do not help on column 40 | Beyond the first 32 columns | Reorder columns or set `delta.dataSkippingStatsColumns` |
| Broadcast hint causes driver OOM | Table is large once decompressed | Remove the hint |
| Job slower after adding workers | More shuffle connections, less local data | Fewer, larger workers |
| Predictive optimisation never runs | Table is external, or has had no recent Databricks commit | Convert to managed; run `VACUUM` once |

## Check yourself

**1. (Recall) How many columns have statistics by default?** The first 32.

**2. (Recall) What does predictive optimisation run?** `OPTIMIZE`, `VACUUM` and `ANALYZE`, plus index refresh, on managed tables.

**3. (Recall) What is the maximum number of liquid clustering keys?** Four.

**4. (Applied) Max task 45 minutes, median 20 seconds, spill only in one task. Diagnosis?** Skew. The spill is a consequence of it.

**5. (Applied) A filter on `year(order_ts) = 2026` scans everything. Rewrite it.** `order_ts >= '2026-01-01' AND order_ts < '2027-01-01'`.

**6. (Applied) Why can clustering by four keys be worse than by two?** Each key weakens the locality of the others, so filtering on one column prunes fewer files, especially on tables below 10 TB.

**7. (Scenario) A dashboard is fast at 11:00 and slow at 09:00. The query is unchanged.** Cold caches and concurrency at the start of the day. Check queue time against execution time before touching SQL.

**8. (Scenario) You inherit a table partitioned by `customer_id`, with 3 million partitions. Plan?** Create a clustered managed table, copy the data, validate counts and sums, switch readers through a view or rename, then retire the old table.

## Interview questions

**1. Tell me about a job you optimised.**
*Strong answer:* Use a five-part shape: the business impact, the evidence, the hypothesis, one change at a time with measurements, and prevention. For example: "The stage's slowest task took 128 minutes against a 25-second median, so I knew that more workers would not help."
*Follow-up:* "How did you make sure the output was still right?" Compare counts, sums and a sample of keys between old and new, or use `EXCEPT` in both directions.
*Weak answer:* "I increased executor memory and it ran faster."

**2. How do you handle data skew?**
*Strong answer:* "I confirm it with the task distribution and key counts. Then I go through the cheapest options: remove NULL and default keys, broadcast the small side, let AQE split skewed partitions, pre-aggregate, and salt only the hot keys as a last resort."
*Follow-up:* "Why did AQE not fix it?" The partition may be below the thresholds; it may be an aggregation instead of a join; or a downstream requirement may prevent the split.
*Weak answer:* "I use salting." This is the last resort, not the first.

**3. Liquid clustering or partitioning?**
*Strong answer:* "Clustering by default: it handles high cardinality and skew, keys can change without a rewrite, and it allows row-level concurrency. I would consider partitioning for multi-terabyte tables with strict time-based lifecycle, or when an external engine relies on directory layout."
*Follow-up:* "What happens to old data when you change keys?" Nothing until it is rewritten. `OPTIMIZE FULL` forces it.
*Weak answer:* "Liquid clustering is the new version of Z-order."

**4. A query is slow. You have five minutes. What do you do?**
*Strong answer:* "Open the query profile. First, waiting or running? Then the operator with the most time. If it is a scan, I compare files pruned with files read. If it is a join, I look at rows in and out for a fan-out. If it is a shuffle, I look for skew and spill. That normally gives a hypothesis in five minutes."
*Follow-up:* "The profile shows 10 million rows entering a join and 4 billion leaving." The join key is not unique or is missing a condition.
*Weak answer:* "I would scale up the warehouse."

**5. When does adding hardware make sense?**
*Strong answer:* "When tasks are even, there is no spill, pruning is good and cores are fully busy. Then the job is limited by CPU, and more cores shorten it at about the same cost, because I pay for less time."
*Follow-up:* "Why the same cost?" Twice the nodes for half the time is the same number of node hours, until coordination overhead grows.
*Weak answer:* "When the job is slow."

## Recap

- Diagnose from evidence: longest stage, then task distribution.
- Data skipping depends on layout. Clustering creates it, and functions on columns destroy it.
- Skew: remove junk keys, broadcast, AQE, pre-aggregate, then salt.
- On managed tables, let the platform handle file sizes and maintenance.
- Change one thing, measure, and verify the output is unchanged.

More practice: tuning cases B1 to B9 in Part 7.

**Sources:** [Liquid clustering](https://learn.microsoft.com/en-us/azure/databricks/tables/clustering), [Data skipping](https://learn.microsoft.com/en-us/azure/databricks/tables/data-skipping), [Predictive optimization](https://learn.microsoft.com/en-us/azure/databricks/optimizations/predictive-optimization), [File size](https://learn.microsoft.com/en-us/azure/databricks/tables/tune-file-size), [Spark UI guide](https://learn.microsoft.com/en-us/azure/databricks/optimizations/spark-ui-guide/), [Query profile](https://learn.microsoft.com/en-us/azure/databricks/sql/user/queries/query-profile)
