# Day 3: Spark internals

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 5–6, Python 5–6), 15 min speaking practice

## Outcomes

You can trace a query from code to tasks, explain why a shuffle happens, read a physical plan, describe executor memory, and explain what Adaptive Query Execution changes at run time.

## Why it matters

This is the most heavily tested topic in data engineering interviews. It also pays off daily: every performance problem you will ever debug is a statement about partitions, shuffles, memory or skew.

## Lesson

### The execution model

Spark runs a **driver** and many **executors**. The driver holds your program, builds the plan and schedules work. Executors run tasks and hold data.

```text
Action (write, count, collect)
  -> Job
      -> Stage 1 (narrow work, up to a shuffle)
      |     -> Task per partition
      -> SHUFFLE
      -> Stage 2
            -> Task per shuffle partition
```

- A **transformation** (`filter`, `join`, `groupBy`) describes work and returns immediately.
- An **action** (`count`, `write`, `collect`) triggers execution and creates one or more **jobs**.
- Each job is split into **stages** at shuffle boundaries.
- Each stage has one **task** per partition. A task is one thread on one core processing one partition.

This gives the most useful mental formula in Spark:

```text
stage time ~ max( slowest single task , total task time / number of cores )
```

If the first term dominates, you have skew, and adding workers will not help. If the second dominates, you have a parallelism or volume problem, and adding cores will help.

### Why lazy evaluation matters

Because nothing runs until an action, Spark sees the entire query first. It can push a filter below a join, read only the needed columns and pick a join algorithm. The cost of laziness is repeated work: if you call `count()` and then `write()` on the same DataFrame, Spark executes the whole lineage twice, unless you cache it.

### Narrow and wide transformations

- **Narrow:** each output partition depends on one input partition. Examples: `filter`, `select`, `withColumn`, `union`. No data moves.
- **Wide:** output partitions need rows from many input partitions. Examples: `groupBy`, most joins, `distinct`, `orderBy`, `repartition`, window functions with `PARTITION BY`. Data must be **shuffled**.

### What a shuffle really does

1. Each map task hashes the key of every row to choose a target partition, usually `hash(key) % number_of_shuffle_partitions`.
2. It sorts or groups its output by target and writes shuffle files to **local disk**.
3. Each reduce task fetches its share from every map task over the **network**.
4. It merges the pieces, spilling to disk if they do not fit in memory.

With 1,000 map tasks and 200 reduce tasks, there are 200,000 blocks to fetch. Shuffle therefore costs serialisation, disk, network and memory together. Reducing the amount of data shuffled (filter early, select fewer columns, broadcast small tables) is nearly always the best optimisation.

### Partitions

There are three different things called partitions. Mixing them up is a classic interview trap:

| Term | Meaning | Controlled by |
|---|---|---|
| Input partitions | How files are split into read tasks | `spark.sql.files.maxPartitionBytes` (128 MB default), file sizes |
| Shuffle partitions | Number of reduce tasks after a shuffle | `spark.sql.shuffle.partitions` (200 default in Spark; can be `auto` on Databricks), AQE |
| Table partitions | Directories on storage, such as `date=2026-10-01` | `PARTITIONED BY` at table design time |

`repartition(n)` performs a full shuffle and produces even partitions. `coalesce(n)` merges existing partitions without a shuffle. It is cheaper but can produce uneven partitions, and because it is narrow it can also reduce the parallelism of the *upstream* stage. `coalesce(1)` before a write can force an entire computation onto one core.

### From code to execution: Catalyst

```text
SQL or DataFrame code
  -> Unresolved logical plan     (parsed; names not checked)
  -> Analysed logical plan       (names and types resolved with the catalog)
  -> Optimised logical plan      (rules: predicate pushdown, column pruning, constant folding)
  -> Physical plans              (candidate algorithms, costed)
  -> Selected physical plan      (then adapted at run time by AQE)
  -> Generated Java code, or Photon operators
```

**Catalyst** is the optimiser. Because SQL and DataFrames both compile to the same plans, they perform the same. A Python UDF is opaque to Catalyst: it cannot look inside, so it cannot push a filter through it, and rows must travel to a Python process and back.

Watch predicate pushdown and column pruning happen:

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
q = (spark.table("orders").join(spark.table("customers"), "customer_id")
        .where(F.col("city") == "Mumbai")
        .select("order_id", "name"))
import io, contextlib
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    q.explain("extended")
plan = buf.getvalue()
analysed  = plan.split("== Analyzed Logical Plan ==")[1].split("== Optimized Logical Plan ==")[0]
optimised = plan.split("== Optimized Logical Plan ==")[1].split("== Physical Plan ==")[0]
first = lambda text, words: next(i for i, l in enumerate(text.splitlines()) if any(w in l for w in words))
print("Analysed : filter above join ->", first(analysed, ["Filter"]) < first(analysed, ["Join"]))
print("Optimised: filter above join ->", "Filter" in optimised and first(optimised, ["Filter"]) < first(optimised, ["Join"]))
```

**Output (from an actual run)**

```text
Analysed : filter above join -> True
Optimised: filter above join -> False
```

You wrote the filter after the join. The analysed plan keeps your order. The optimised plan has moved it below the join, so the join receives fewer rows.

### Join strategies

| Strategy | How it works | Chosen when | Cost |
|---|---|---|---|
| Broadcast hash join | Small side is sent to every executor as a hash table; large side is not shuffled | One side is below the broadcast threshold (10 MB statically in Spark; AQE uses run-time size and Databricks raises the adaptive threshold) | Memory on every executor and on the driver |
| Shuffle hash join | Shuffle both sides, build a hash table per partition from the smaller side | One side is much smaller but too big to broadcast | One hash table per partition must fit in memory |
| Sort-merge join | Shuffle both sides, sort by key, merge | Default for two large equi-join inputs | Shuffle plus sort; robust because it can spill |
| Broadcast nested loop, or cartesian | Compare every pair | No equality condition | Grows with rows A times rows B |

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
def strategy(df):
    p = df._jdf.queryExecution().sparkPlan().toString()
    return next(s for s in ("BroadcastHashJoin", "SortMergeJoin", "BroadcastNestedLoopJoin", "CartesianProduct") if s in p)

a, b = spark.range(1_000_000).toDF("k"), spark.range(1000).toDF("k")
print("hint broadcast      :", strategy(a.join(F.broadcast(b), "k")))
print("hint merge          :", strategy(a.hint("merge").join(b, "k")))
print("range condition only:", strategy(a.join(F.broadcast(b), a.k > b.k)))
```

**Output (from an actual run)**

```text
hint broadcast      : BroadcastHashJoin
hint merge          : SortMergeJoin
range condition only: BroadcastNestedLoopJoin
```

An outer join limits which side can be broadcast. In a `LEFT JOIN` you may broadcast only the right side, because every left row must appear exactly once and each executor sees only part of the left table.

### Memory inside an executor

```text
Executor JVM heap
 |-- Reserved memory: 300 MB
 |-- User memory: ~40% of the rest   (your objects, UDF state)
 |-- Unified Spark memory: ~60% of the rest (spark.memory.fraction)
        |-- Execution: shuffles, joins, sorts, aggregations
        |-- Storage: cached data
        (each can borrow from the other; execution can evict storage)
Off-heap / overhead: Photon, Python workers, network buffers
```

- **Spill** happens when execution memory is insufficient. Spark writes partial data to disk, then reads it back. The job survives but slows down.
- **Out of memory on an executor** usually means one partition is far too large (skew), a huge broadcast, a big row (`collect_list`, exploded JSON), or Python workers exceeding their limit.
- **Out of memory on the driver** usually means `collect()`, `toPandas()`, too many tasks or files to track, or a large broadcast table being assembled there.

### Adaptive Query Execution

A static plan is built from estimates. **AQE** re-plans after each shuffle, using real sizes. It is on by default. It can:

1. **Coalesce shuffle partitions.** It merges many tiny partitions into fewer reasonable ones.
2. **Change join strategy.** A planned sort-merge join becomes a broadcast join when one side turns out to be small after filtering.
3. **Split skewed partitions.** A partition much larger than the median is divided into several tasks, and the matching side is duplicated.
4. **Propagate empty relations.** If one side is empty, the join is skipped.

AQE cannot act before the first shuffle, cannot split a single hot key in an aggregation the way it does in a join, and cannot fix a bad data model.

### Spark Classic and Spark Connect

In classic Spark your Python process talks directly to a JVM driver. With **Spark Connect** your client builds an unresolved plan and sends it over gRPC to a server. Serverless and standard-mode compute use this design. The consequences are practical: client crashes do not take down the server, versions can differ, `sc` and RDDs are unavailable, and analysis errors appear when a plan is sent instead of on the line that wrote it.

## Learn by example

**Problem.** Produce KiranaKart revenue by customer city. `orders` has 2 billion rows, `customers` has 5 million.

**Naive solution.**

*Python · Not executed here*

```python
from pyspark.sql import functions as F
@F.udf("string")
def norm(c): return c.strip().title() if c else None

result = (spark.table("silver.orders")
    .join(spark.table("silver.customers"), "customer_id")
    .withColumn("city", norm("city"))
    .where("status = 'DELIVERED'")
    .groupBy("city").agg(F.sum("total_amount").alias("revenue")))
```

**What goes wrong.** The UDF runs once per joined row, 2 billion times, although only 5 million cities exist. Rows are serialised to Python and back. Photon stops at the UDF.

**Improved solution.** Transform the small table first, use built-in functions, and aggregate before joining.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
cust = spark.table("customers").select("customer_id", F.initcap(F.trim("city")).alias("city"))
by_customer = (spark.table("orders").where("status = 'DELIVERED'")
    .groupBy("customer_id").agg(F.sum("total_amount").alias("revenue")))
result = by_customer.join(cust, "customer_id").groupBy("city").agg(F.sum("revenue").alias("revenue"))
result.orderBy(F.desc("revenue")).show()
```

**Output (from an actual run)**

```text
+---------+-------+
|     city|revenue|
+---------+-------+
|   Mumbai|3325.00|
|    Delhi|3029.00|
|Bengaluru|3002.00|
|Hyderabad|1335.00|
+---------+-------+
```

The first aggregation reduces 2 billion rows to at most 5 million **before** the join. Map-side partial aggregation means that even the first shuffle carries only one partial sum per customer per task.

> Aggregating before a join is safe here because `customer_id` is unique in `customers`. If it were not, the join would multiply the partial sums. Always state this assumption aloud in an interview.

## Lab: read a real execution

Use classic compute if you have it (Spark UI), or the query profile on Free Edition.

1. Run `spark.table("kirana_dev.practice.orders_big").groupBy("store_id").count().collect()`.
2. Find the job, its stages, and the number of tasks in each. Explain why there are two stages.
3. Run `explain("formatted")`. Identify the scan, partial aggregate, exchange and final aggregate.
4. Turn AQE off with `spark.conf.set("spark.sql.adaptive.enabled", "false")`, rerun, and compare the task count in the second stage. On serverless this setting may not be permitted; skip the step if so.
5. **Check:** with AQE on, the final stage has far fewer tasks than the shuffle partition setting, because the result has only 400 groups.

## Decision table

| Need | Use | Not |
|---|---|---|
| Fewer output files after a filter | `coalesce(n)`, or let optimised writes handle it | `repartition(1)` |
| Even partitions before heavy work | `repartition(n, "key")` | `coalesce` |
| Join with a table that fits in memory | Broadcast | Sort-merge |
| Reuse one DataFrame several times | `cache()` on classic, or write a temporary table | Recomputing |
| Small result in Python | `limit(n).toPandas()` | `toPandas()` on everything |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| `Total size of serialized results is bigger than spark.driver.maxResultSize` | `collect()` or `toPandas()` on large data | Write to a table; aggregate first |
| One task runs for an hour, others finish in seconds | Skewed key | Day 6: AQE skew join, salting, filter null keys |
| Stage has 1 task and is slow | One unsplittable file (gzip) or `coalesce(1)` | Splittable format; `repartition` after read |
| `Could not execute broadcast in 300 secs` | Table is too large, or the subquery building it is slow | Remove the hint; fix the subquery |
| Values change between runs | Non-deterministic function, such as `rand()` or `row_number()` with ties, recomputed after task retry | Deterministic ordering; persist before reuse |

## Check yourself

**1. (Recall) What creates a new stage?** A shuffle boundary.

**2. (Recall) How many tasks are in a stage?** One per partition of that stage's input.

**3. (Recall) Name three things AQE does.** Coalesces shuffle partitions, switches join strategy, and splits skewed join partitions.

**4. (Applied) A cluster has 10 workers with 8 cores. A stage has 400 tasks of 30 seconds. Estimate the time.** 400 / 80 = 5 waves of 30 seconds, about 2.5 minutes, assuming even tasks.

**5. (Applied) Why can `coalesce(1)` make a job much slower than `repartition(1)`?** `coalesce` is narrow, so the upstream computation in that stage also runs in one task. `repartition` adds a shuffle, so upstream work stays parallel.

**6. (Applied) Which side of a LEFT JOIN can be broadcast?** The right side.

**7. (Scenario) You doubled the workers and the runtime did not change. What is your first hypothesis?** Skew or another single-task bottleneck, because stage time is limited by its slowest task. Check the task duration distribution.

**8. (Scenario) A colleague calls `df.count()` after every step "to check". What is the cost, and what would you suggest?** Each count reruns the lineage. Use pipeline metrics or expectations, or count once after persisting to a table.

## Interview questions

**1. What happens when I run `df.groupBy("city").count().show()`?**
*Strong answer:* "`show` is the action. The driver resolves the plan against the catalog, Catalyst prunes to the city column, and the physical plan has a partial aggregate, an exchange and a final aggregate. That is two stages. Stage one has one task per input partition: it reads, counts per city locally and writes shuffle files. The exchange hashes on city. AQE looks at the real sizes and merges small partitions. Stage two sums the partial counts, and `show` returns 20 rows to the driver."
*Follow-up:* "Why partial aggregation?" It sends one row per city per task over the network instead of every input row.
*Weak answer:* "It groups the data and shows it." It does not mention stages or the shuffle.

**2. Compare broadcast hash join and sort-merge join.**
*Strong answer:* "Broadcast avoids shuffling the large side, so it is usually fastest when one side is small. The risk is memory, because the table is held on the driver during collection and on each executor. Sort-merge shuffles and sorts both sides and can spill, so it handles any size."
*Follow-up:* "Your 5 MB table on disk caused an out-of-memory error when broadcast." Parquet is compressed and columnar; in memory it can be many times larger. Statistics can also be missing or wrong.
*Weak answer:* "Broadcast for small tables, sort-merge for big tables", with no reason.

**3. Repartition or coalesce?**
*Strong answer:* "`repartition` shuffles and gives even partitions, so I use it to increase parallelism or to distribute by key. `coalesce` only merges partitions, so it is cheap for reducing file count after a selective filter. The danger is that a drastic coalesce reduces the parallelism of the whole upstream stage."
*Follow-up:* "What do you do on Databricks today?" Usually neither for file sizes, because optimised writes and predictive optimisation handle it on managed tables.
*Weak answer:* "Repartition increases, coalesce decreases."

**4. Why are Python UDFs slow, and what are the alternatives?**
*Strong answer:* "Rows are serialised from the engine to a Python process and back, one at a time for plain UDFs. Catalyst cannot optimise across them, and Photon cannot run them. I use built-in functions first, then SQL expressions or higher-order functions, then pandas UDFs, which move Arrow batches and use vectorised operations, and only then plain UDFs."
*Follow-up:* "When is a UDF right?" Logic that built-ins cannot express, such as calling a proprietary library, applied after the data has been reduced.
*Weak answer:* "Python is slower than Scala." For DataFrame code, both compile to the same plan.

**5. How do you decide the number of shuffle partitions?**
*Strong answer:* "I let AQE choose and set the initial number high enough, because AQE can merge partitions but not create more in the normal case. If I must set it, I aim for roughly 100 to 200 MB per partition: shuffle size divided by 128 MB, and at least the number of cores. For 1 TB that is about 8,000."
*Follow-up:* "What does streaming change?" Stateful streaming fixes the number of state partitions at the first run, because state is stored per partition. Changing it later needs a new checkpoint.
*Weak answer:* "The default is 200, so I keep it."

## Recap

- Stage time is limited by the slowest task or by total work divided by cores.
- Shuffles cost disk, network, serialisation and memory. Shrink data before them.
- Catalyst optimises what it can see. UDFs hide work from it.
- AQE uses real sizes after each shuffle.
- Three meanings of "partition": input, shuffle and table.

**Sources:** [Adaptive query execution](https://learn.microsoft.com/en-us/azure/databricks/optimizations/aqe), [Spark tuning guide](https://spark.apache.org/docs/latest/sql-performance-tuning.html), [Serverless limitations](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations)
