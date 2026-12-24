# Part 3: Interview question bank

**How to use this part.** 150 questions with full answers, eight worked system designs and twelve behavioural questions. None of the questions repeats one from the lessons. Cover the answer, speak for one minute, then compare. Mark each question as *green* (complete), *yellow* (half) or *red*. Repeat only yellow and red ones.

The label shows the depth. **Medium**: expected from everyone at senior level. **Hard**: separates a good from an average candidate. **Expert**: you do not need all of them, but two or three good answers make you memorable.

An answer has a structure: first the direct answer in one sentence, then the mechanism, then a limit or an example. The answers below follow it.

## Spark: questions 1 to 30

**1. (Medium) You call one action, and the Spark UI shows four jobs. Why?**

One action can start several jobs. Typical reasons: a broadcast join collects the small table in its own job; a global sort or a range partitioning first samples the data to find the boundaries; `show()` and `take()` read one partition first and more only if there are not enough rows; reading CSV or JSON without a schema starts an inference job; and with adaptive execution, each query stage appears as its own job. So the number of jobs is no sign of a problem. Look at which one takes the time.

**2. (Medium) A cell with a wrong cast runs without an error. The error appears ten cells later in `write`. What do you tell a junior colleague?**

Transformations only build a plan. Names and types are checked when the plan is analysed, but the *data* is read only when an action runs. So a bad value fails at the first action that needs this column, wherever it is. To find the origin, look at the expression in the error message, or test the steps with a small action. A useful habit: use `try_cast` for untrusted data and count the nulls, so that errors become data that you can check instead of a surprise at the end. With Spark Connect, even unknown column names may be reported later, because analysis happens on the server when it is needed.

**3. (Hard) You cache a DataFrame, and then another job appends to the source table. What does your cached DataFrame show?**

The cache belongs to a *plan*, and it is filled at the first action, one partition at a time. A partition that was never read is not cached. If the same session writes to a Delta table, Spark refreshes dependent cache entries. If another cluster writes, your session keeps the cached partitions, and your result can be old. A partition that was evicted is computed again, so in theory you can mix old and new data; with Delta, the snapshot of the DataFrame limits this risk. The practical rule: cache only within a short job, for data that is used several times, and call `unpersist()`. If you need a stable copy, write a table.

**4. (Hard) Explain how execution memory and storage memory share an executor.**

Both use one region (by default 60% of the heap minus 300 MB). *Execution* is for shuffles, joins, sorts and aggregations. *Storage* is for cached data and broadcast variables. Each may borrow free space from the other. If execution needs space, it can evict cached blocks down to a protected share (50% of the region by default). The other direction does not work: storage cannot evict execution. This explains a common picture: caching a large table makes a join slower, because the cache first occupies the memory, and the join spills until blocks are evicted. Photon uses memory outside the heap in addition, and Databricks sets it for you.

**5. (Medium) How do you tell an out-of-memory error on the driver from one on an executor?**

Look at where it happens. *Driver:* the notebook loses its state or "the driver is up but not responsive"; causes are `collect()`, `toPandas()`, a large broadcast (the driver collects it first), or a plan with thousands of columns or files. *Executor:* the UI shows "executor lost" or exit code 137, tasks repeat, and usually one stage or one partition is responsible; causes are skew, `explode`, large arrays in `collect_list`, or Python workers that need memory outside the JVM. More workers do not repair the first kind at all, and the second kind only if the data is spread evenly.

**6. (Hard) What does `FetchFailedException` mean, and why is more memory often the wrong answer?**

A task wanted to read shuffle data from another executor and did not get it. The cause is nearly always the *other* executor: it was killed because of memory, its spot VM was taken away, or it was in a long garbage collection. Spark then runs the lost tasks of the earlier stage again. So look for the first lost executor and its reason, not for the task with the message. Repairs: remove the skew, use smaller partitions, use on-demand VMs for long shuffles, or activate decommissioning so that shuffle data moves before the VM disappears.

**7. (Expert) The plan shows `ReusedExchange`. What does it mean, and how do you lose it by accident?**

Two parts of the plan need the same data in the same partitioning, so Spark runs the shuffle or broadcast once and reads it twice. This happens, for example, if you join an aggregate with its own source. Spark compares the *normalised plan* of both sides. You lose it if the sides differ: other columns, another filter, or a non-deterministic function such as `rand()` or `uuid()`. Then the same table is read twice. If you see two scans of the same large table in the query profile, first make both branches equal. Only then think about a temporary table.

**8. (Medium) Compare `monotonically_increasing_id()`, `row_number()` and an identity column.**

`monotonically_increasing_id()` puts the partition number into the upper bits. It is unique and cheap, but it has gaps and changes when the partitions change, so it is not a stable key. `row_number()` over the complete table gives 1 to n without gaps, but moves all rows into one partition. An identity column is assigned at writing by the table: unique, with possible gaps, and by default it turns off concurrent writes to the table. If you need a key that is the same after a rebuild, none of the three is right: use a hash of the business key.

**9. (Medium) `orderBy`, `sort`, `sortWithinPartitions`: what is the difference in cost?**

`orderBy` and `sort` are the same: a total order, which needs a sampling step and a shuffle by range. `sortWithinPartitions` sorts each partition on its own, without a shuffle. For better file layout before writing, sorting within partitions is usually enough. Do not sort before a write or an aggregation in the hope that the order remains: the next shuffle destroys it, and a table has no guaranteed order for its readers. Sort only at the very end, where a person or a file needs it.

**10. (Expert) Explain dynamic file pruning. When does it not work?**

In a star join, the filter is on the dimension: `WHERE stores.zone = 'South'`. The fact table has no filter of its own. Dynamic *partition* pruning calculates the matching keys from the dimension at run time and reads only these partitions. Dynamic *file* pruning does the same with the minimum and maximum values of files, so it also works for clustered tables. It does not help if the join key has no relation to the layout (each file contains every store), if the dimension has no selective filter, if the join type needs all fact rows, or if the dimension is too large for a broadcast. So cluster the fact table by the join key that is most often behind a filter.

**11. (Hard) When does Spark prefer a shuffled hash join to a sort-merge join?**

Both shuffle both sides. The hash join then builds a hash table of the smaller side per partition and saves the sorting. That is faster if the smaller side of *each partition* fits in memory. The sort-merge join can spill, so it is safer for unknown sizes. Open source Spark prefers sort-merge by default. Photon usually uses a shuffled hash join, because its implementation can spill. AQE can also change to a hash join when the partitions turn out to be small. You can ask for it with the hint `SHUFFLE_HASH`, but only if you know the size and it stays like that.

**12. (Medium) A broadcast join fails with a timeout. What are your options?**

The driver did not receive or distribute the small side within the limit (300 seconds by default, `spark.sql.broadcastTimeout`). The usual cause is not the network. The "small" side is the result of a slow query, or the estimate was wrong and it is large. Options: write the small side to a table first, so that it is fast and its size is known; filter and select columns before the broadcast; remove the hint so that AQE decides with real sizes; and only then increase the timeout. There is also a hard limit: a broadcast table may not be larger than 8 GB.

**13. (Expert) Join events with price periods: `event_ts BETWEEN start AND end`. It takes hours. Why, and what do you do?**

A condition without equality has no key for a shuffle. Spark compares each event with each period (nested loop). Add an equality. If there is one, such as the product, put it into the condition; often this is enough. If not, make one: divide time into bins, such as days, repeat each period once for each day that it touches, and join on `day` and the exact condition. Databricks can do this for you: the range join optimisation with the hint `RANGE_JOIN(p, 3600)`, where the number is the size of the bin. Choose a bin about as long as a typical period. Too small means many copies; too large means many comparisons.

**14. (Medium) What changes for an old job when ANSI mode is on?**

Silent errors become visible. An invalid cast, an integer overflow, a division by zero or an array index that does not exist raises an error instead of returning null or a wrong number. ANSI is the default in Spark 4 and in SQL warehouses. When migrating, do not simply turn it off. Find the places, decide each time whether null is a valid result, and write `try_cast`, `try_divide` or `NULLIF` there. You then have a visible decision in the code instead of a global setting that hides new errors.

**15. (Medium) How do null values behave in `GROUP BY`, `JOIN`, `COUNT` and `DISTINCT`?**

`GROUP BY` and `DISTINCT` treat all nulls as one group. An equality join never matches nulls, not even with each other; use `<=>` if they should. `COUNT(*)` counts rows, `COUNT(col)` ignores nulls, and `COUNT(DISTINCT a, b)` ignores each row in which *one* of the columns is null. That last case surprises many people: the result is smaller than the number of groups in `GROUP BY a, b`. Also, all rows with a null join key go to the same shuffle partition in a left join, so many null values can cause skew although they never match.

**16. (Hard) What is Spark Connect, and what does it change for your code?**

The client no longer runs inside the driver. It sends an unresolved plan over gRPC to the server and receives Arrow results. Serverless and standard compute, Databricks Connect and Spark in an IDE use it. Consequences: there is no `sparkContext`, no RDD API and no access to the JVM (`df._jdf`); analysis errors can appear later; and many small calls that need the schema, such as `df.columns` in a loop, each cost a round trip. The benefits: a client cannot crash the driver, versions of client and server are less dependent on each other, and several users are better isolated.

**17. (Medium) A query runs well until you add `explode`. What happens, and what do you do?**

`explode` multiplies rows and copies *all* selected columns into each new row, also a 5 KB JSON text. An order with 1,000 items then creates 5 MB. Select only the columns you need before you explode, and filter the array first with `filter()`. If you only need a sum per order, do not explode at all: `aggregate()` or `transform()` works inside the row and needs no shuffle afterwards. Also check the size of single arrays. One row with a million elements cannot be split over tasks.

**18. (Hard) `reduceByKey` and `groupByKey`: why does this old question still matter for DataFrames?**

`reduceByKey` combines values on each partition before the shuffle, `groupByKey` sends every value. DataFrame aggregations such as `sum` do the first automatically (`HashAggregate` appears twice in the plan). But some functions cannot be combined in a small form: `collect_list`, exact percentiles, `applyInPandas` and most UDAFs send all rows, like `groupByKey`. So the principle is still current: ask of each aggregation how large its partial result is. For `sum` it is one number, for `collect_list` it is everything.

**19. (Expert) How does Spark execute `COUNT(DISTINCT a), COUNT(DISTINCT b)` in one query, and why is it slow?**

With different distinct columns, Spark uses an `Expand` operator: each row is copied once for each distinct column, with a group number. Then it removes duplicates per group and counts. Three distinct counts can therefore triple the shuffled data. Alternatives: `approx_count_distinct`, if 2% to 5% error is acceptable; HLL sketches that you store per day and combine later; or separate aggregations that you join, if the columns have few values. Show that you would ask first how exact the number must be.

**20. (Medium) What is wrong with `row_number() OVER (ORDER BY ts)`?**

There is no `PARTITION BY`, so Spark moves all rows into one partition and warns about it. On large data, this is one task that runs for hours or fails. If you only need the newest 100 rows, use `ORDER BY ts DESC LIMIT 100`: each partition keeps its 100 best rows, and nothing else is moved. If you need a number for each row, ask why. A key does not need to be consecutive. If it really must be, calculate the row count per range partition and add the offset.

**21. (Hard) Can you use an accumulator to count bad rows in production?**

Only as a hint. Spark guarantees exactly-once updates for accumulators only inside *actions*. In transformations, a repeated or speculative task counts twice, and a cached or recomputed partition counts again or not at all. An optimised plan may also skip your code. Accumulators are not available with Spark Connect. For reliable numbers, make the count part of the data: write bad rows to a quarantine table, use `df.observe()` for metrics during the write, or read the operation metrics from the Delta history.

**22. (Expert) What are the risks of speculative execution?**

Spark starts a second copy of a slow task and uses the result of the faster one. That helps with a slow machine. It does not help with skew: the copy has the same large partition. The risk is side effects. If a task calls an API or writes to a database with `foreachPartition`, both copies do it. Writes to Delta are safe, because only committed files count. So activate it only for clusters with unreliable nodes and tasks without external effects, or make the external write idempotent. The same problem exists for normal task retries, just less often.

**23. (Hard) How does Spark decide the number of partitions when it reads files?**

The target size per partition is 128 MB (`spark.sql.files.maxPartitionBytes`). Large files that can be split are divided, small ones are packed together. For packing, each file counts as if it were 4 MB larger (`openCostInBytes`), because opening it costs time. So 10,000 files of 10 KB do not become one partition, but about 300. A gzip CSV cannot be split and is always one partition. Row groups in Parquet are the smallest unit that makes sense. If a stage after the read explodes the data, use a smaller value, so that each task starts with less.

**24. (Medium) Code with 300 calls to `withColumn` in a loop needs ten minutes before the first job starts. Why?**

Each call creates a new projection and analyses the complete plan again. Three hundred nested projections take much longer to analyse and optimise than one. The time is spent on the driver, and no executor is working. Build a list of expressions and use one `select`, or `withColumns` with a dictionary. The same symptom, an idle cluster and a busy driver, also comes from iterative joins in a loop, thousands of `union` calls and very many files in a listing.

**25. (Expert) What is whole-stage code generation, and when does it stop?**

Instead of calling each operator for each row, Spark generates one Java function for a chain of operators. This removes virtual calls and keeps values in CPU registers. In the plan you see it as `*(2)` before the operators. It stops if the generated method becomes too large (the JVM does not compile methods over 8 KB of bytecode to native code and rejects methods over 64 KB), for example with hundreds of columns or long `CASE` expressions, and at operators such as Python UDFs. Photon follows another idea: it processes columns in batches with native C++ code and does not generate Java for its part.

**26. (Hard) `cache()`, `checkpoint()` and `localCheckpoint()`: when do you use which?**

`cache()` keeps the data and the lineage. If a block is lost, Spark recomputes it. `checkpoint()` writes to reliable storage and *cuts the lineage*. `localCheckpoint()` cuts it too, but stores on the executors, so a lost node means a failed job. You need to cut the lineage in iterative algorithms such as connected components: without it, the plan grows with each round until the driver is overloaded. On Databricks, writing an intermediate Delta table is usually better. It has the same effect, you can inspect it, and other sessions can use it.

**27. (Medium) A test with `collect_list` fails sometimes. Why?**

The order of elements depends on the order in which partitions arrive after the shuffle. That is not deterministic. Sorting the DataFrame before the aggregation is no guarantee. Make the order part of the value: `array_sort(collect_list(struct(ts, value)))` and then `transform` to extract the value. The same applies to `first()` and `last()` without an order; use `min_by` or `max_by`. This error is unpleasant because it does not appear on a small cluster with one partition.

**28. (Hard) What is the difference between `TIMESTAMP` and `TIMESTAMP_NTZ`? Which one do you choose for `order_ts`?**

`TIMESTAMP` is a point in time. It is stored in UTC and shown in the time zone of the session. `TIMESTAMP_NTZ` is a date and time without a zone: what the wall clock shows. For events, such as an order, use `TIMESTAMP`. For a planned time, such as "the shop opens at 07:00", NTZ is right. The danger is mixing them: a source sends local time without a zone, and a session in UTC reads it as UTC. All orders of the first five and a half hours of an Indian day then belong to another day. Convert once in silver with an explicit zone, and calculate the business date there, not in each report.

**29. (Medium) A CTE is used three times in a query. Is it calculated three times?**

Possibly. A CTE is a name for a query, not a stored result. Spark inserts it at each place. If the plans are identical, exchange reuse can avoid double work, but this is not guaranteed. A temporary view behaves the same. If the CTE is expensive and used several times, write it to a temporary table and measure. There is also a question of correctness: a CTE with `rand()`, `uuid()` or `current_timestamp()` in several places can give surprising results. Fix such values once, in a table.

**30. (Hard) What does `ANALYZE TABLE ... COMPUTE STATISTICS` give the optimiser that AQE does not?**

AQE reacts during execution, with real sizes after each shuffle. But the join *order* is chosen before. With column statistics (number of different values, minimum, maximum, nulls), the cost-based optimiser can estimate the result size of each join and start with the most selective one. In a query with five tables, this matters more than any later correction. For Unity Catalog managed tables, predictive optimisation collects statistics automatically. For external tables, you must do it. After a massive change of the data, old statistics are worse than none.

## Delta Lake: questions 31 to 50

**31. (Hard) Two jobs update different rows of the same table at the same time. When does one of them fail?**

Without row-level concurrency, Delta checks at file level. If both rewrite the same file, the second commit fails with a concurrent modification error, although the rows are different. With row-level concurrency, Databricks compares the changed rows and combines both changes. The requirements are deletion vectors (and row tracking for some cases) and a table without partitions, with or without liquid clustering. It still fails if both change the same row. So first design the jobs so that they write separate keys, name these keys in the `MERGE` condition, and add retries for the rest.

**32. (Hard) What is the difference between `WriteSerializable` and `Serializable` in Delta?**

`WriteSerializable` is the default. Only *writes* are in a serial order. So the history can show an order of commits that no real sequence of read-and-write operations would have produced. Example: a job reads the table, finds no row and inserts a default; at the same time another job inserts rows. Both succeed. With `Serializable`, the first one fails, because what it read has changed. Use it only for tables where a decision depends on "nothing else was added", because you pay with more conflicts. Most pipelines do not need it, because each table has one writer.

**33. (Medium) `MERGE` fails with "multiple source rows matched". Your colleague suggests `dropDuplicates`. What do you say?**

The error protects you: the result would depend on which source row comes last. `dropDuplicates` on the key removes the error and keeps a random row, so the wrong price can win. Decide which row is right, normally the newest by a sequence column, and select it with `row_number` or `max_by`. Then ask why there are duplicates. Either several changes per key are normal (CDC), or the join key is not the real key, for example because `source_system` is missing. In the second case, removing duplicates destroys data.

**34. (Expert) Describe how `MERGE` works inside, and three ways to make it cheaper.**

It has two phases. First, it joins source and target to find the files with matching rows. Second, it writes: with deletion vectors, it marks old rows and writes new ones; without them, it rewrites the complete files. Rows that do not match are inserted. Cheaper: (1) read fewer target files, with a condition on the clustering column, such as `t.order_date >= '2026-11-01'`, or calculated from the source; (2) write less, with `WHEN MATCHED AND t.hash <> s.hash`, so that unchanged rows are not written; (3) a layout that matches the key, so that changes hit few files. If no row can match, use `INSERT` instead. Look at `numTargetFilesAdded` and `numTargetRowsCopied` in the history to see which phase is expensive.

**35. (Hard) You must replace one day in a table. Compare the ways to do it.**

- `DELETE` and then `INSERT` are two commits. Readers can see the day empty in between, and a crash leaves it empty.
- `INSERT ... REPLACE WHERE order_date = '...'` is one commit and checks that the new rows match the condition. An empty source empties the day, which can be right or dangerous.
- `INSERT ... REPLACE USING (order_date)` replaces the values that occur in the source. With an empty source, nothing is deleted.
- `partitionOverwriteMode = dynamic` is the old way for partitioned tables and is not recommended for new work.

I use `REPLACE WHERE` for a planned day, because I want the job to fail if rows of another day are in the source.

**36. (Medium) Schema enforcement and schema evolution: who decides, and when do you allow what?**

Enforcement is the default: a write with an unknown column or a type that does not fit fails. Evolution must be allowed per write (`mergeSchema`) or per statement (`WITH SCHEMA EVOLUTION`). I allow it in bronze, where a new column is information. In silver and gold it is a change of a contract: it needs a pull request, because consumers depend on it. Evolution adds columns; it does not rename them. If the producer renames `cust_id` to `customer_id`, you get two columns, and the old one is null from this day on. Only a check on null values finds that.

**37. (Hard) How can Delta rename a column without rewriting the files?**

With column mapping. The table metadata connects a stable physical name in the Parquet file with a logical name. A rename or a drop changes only the metadata. The price: the table needs a newer protocol, so old readers cannot open it; and a dropped column is still physically in the files until they are rewritten (`REORG ... APPLY (PURGE)`), which matters for personal data. Streams that read from this table stop at such a change and need a `schemaTrackingLocation`. So a rename is cheap for you and expensive for others. Often a view with the new name is the kinder way.

**38. (Hard) How does the change data feed work today, and what can you not do with it?**

It returns the row-level changes between versions with `_change_type`, `_commit_version` and `_commit_timestamp`. The older version needs a table property and writes extra change files during updates. The newer *automatic* change data feed calculates the changes when you read, based on row tracking, and needs no setting per table. Limits: with the older one you cannot see changes from the time before it was switched on. In both, changes disappear when the table history is cleaned. So it is a transport, not an archive. If you need the history for years, write the feed to your own table.

**39. (Medium) Which problems do identity columns cause in a pipeline?**

By default, the table no longer accepts concurrent writes. (There is a Beta feature for concurrent identity columns on managed tables.) The numbers have gaps, so nobody may read a meaning into them. After a complete rebuild, the same customer gets another number, and all facts that stored the old one are wrong. For keys that must survive a rebuild, use a hash of the business key and the validity start, for example `sha2(concat_ws('|', source, id, valid_from), 256)`. Joins on long text cost more; `xxhash64` is smaller, but at some billions of rows a collision becomes possible.

**40. (Medium) What is the difference between optimised writes, auto compaction and `OPTIMIZE`?**

*Optimised writes* act before writing: a shuffle collects data so that each task writes fewer, larger files. *Auto compaction* runs right after the write on the same cluster and combines small files. `OPTIMIZE` is a separate operation that creates larger files and applies the clustering. For managed tables, predictive optimisation starts it when it is worth it. For a stream with short batches: optimised writes cost latency, auto compaction costs a little time per batch, and `OPTIMIZE` costs separate compute. I start with the automatic settings on managed tables, and look at the average file size before I change something.

**41. (Hard) After an upgrade, another team's old cluster cannot read your table. What happened?**

A table feature raised the protocol of the table. Each table states which reader and writer features a client must understand: deletion vectors, column mapping, type widening, row tracking and so on. An older client refuses, so that it does not read wrong results. Reading a table with deletion vectors without knowing them would show deleted rows. Options: upgrade the client; remove the feature with `ALTER TABLE ... DROP FEATURE`, which rewrites data in some cases; or offer another access path, such as OpenSharing or compatibility mode. To prevent it: know the clients of a table before you change its features.

**42. (Expert) You filter by `request_id`, a random UUID, and data skipping does not help. Why, and what are your options?**

Skipping uses the minimum and maximum of each file. Random values cover the whole range in every file, so each file could contain the value. If you often search for single IDs, cluster by this column: then each file covers a small part of the range. For long text there is another trap: only the first characters are stored in the statistics (32 by default). If all values start with `https://www.kirana...`, all minimums look equal. Store a hash or a shorter key in its own column. If you need single rows in milliseconds, this is not a task for Delta. Synchronise the data to Lakebase.

**43. (Medium) Shallow clone or deep clone: which one for a test, which one for a backup?**

A shallow clone copies only metadata and points to the source files. It is ready in seconds, and its own changes are written to new files. That is ideal for a test on production data. A deep clone copies the files, and a repeated run copies only changes, so it is suitable for a backup or a migration. Two traps: a shallow clone is not a backup, because it depends on the files of the source. And neither works for streaming tables and materialized views; there you use `CREATE TABLE AS SELECT` or rebuild them from the source.

**44. (Expert) You restore a table to yesterday's version. What happens in the stream that reads from it?**

`RESTORE` is a new commit. It adds old files again and removes newer ones. For the table, this is clean, and the history is complete. For a stream it is a change that is not an append: files that are added again count as new data, or the stream stops because of a change in existing rows. In the first case, consumers receive rows a second time. So before a restore, list the consumers from lineage, stop the streams, and decide for each: is its `MERGE` idempotent, do we use `skipChangeCommits`, or do we rebuild it? A restore of one table repairs one table, not the pipeline.

**45. (Hard) What is row tracking, and what depends on it?**

Each row gets a stable ID and the version of its last change. This information survives `OPTIMIZE` and updates. Without it, Delta knows files, not rows. It is the basis for incremental refresh of materialized views, for the automatic change data feed and for some cases of row-level concurrency. It costs some storage and a little write time. If a materialized view is always calculated completely, check whether row tracking is on for the source tables. That is one of the most common causes.

**46. (Medium) A table has 500 columns. Queries filter by column number 180 and read everything. Why?**

Delta collects file statistics for the first 32 columns by default. For managed tables with predictive optimisation, the columns are chosen more intelligently. If column 180 has no statistics, no file can be skipped. Set `delta.dataSkippingStatsColumns` to the columns that people filter by, or move them to the front, and run `ANALYZE TABLE ... COMPUTE DELTA STATISTICS` for existing files. Do not collect statistics for long text columns: they cost time during each write and help nobody.

**47. (Hard) You ran `VACUUM`, but the storage bill did not fall. What do you check?**

1. The retention: only files that left the table more than 7 days ago (default) are deleted.
2. The storage account: with *soft delete* or *versioning* in ADLS, deleted files continue to cost money for the configured time.
3. The mode: `VACUUM ... LITE` uses the log and does not see files that were never committed, such as those from aborted writes. Run the full mode from time to time.
4. Other owners: deep clones, checkpoints, landing files and unmanaged folders are not part of the table.
5. A shallow clone may still need the files.

Compare the size from `DESCRIBE DETAIL` with the size of the folder. The difference shows where to look.

**48. (Medium) A partner works with Snowflake and wants to read your table as Iceberg. Do you copy it?**

No copy is needed. A managed Delta table can write Iceberg metadata in addition (Iceberg reads, formerly UniForm), and Unity Catalog offers an Iceberg REST catalog, so other engines read the same Parquet files. A managed Iceberg table is another option, which external engines can also write. Conditions: external access must be enabled on the metastore, and the principal needs `EXTERNAL USE SCHEMA`. Check two limits before you promise it: which table features the other side supports, and that row filters and masks are not simply passed on to an external engine.

**49. (Expert) Planning a query on a table with 3 million files takes 90 seconds. What is slow, and what do you do?**

Before a file is read, the driver builds the snapshot from the log: the last checkpoint plus the newer commits, with one entry and statistics per file. With 3 million files, this alone is gigabytes. So the time does not depend on the amount of data, but on the number of files. Combine small files (at 256 MB, 3 million files would be 750 TB, so there are certainly many tiny ones), remove partitioning that is too fine, reduce the statistics to useful columns, and write less often. More workers change nothing. This is a good example of a problem that you find in the time *before* the first job.

**50. (Hard) You must delete 30% of the rows of a 100 TB table. How?**

First ask whether it is one time or regular, and whether it must be physical. For regular deletion by age, use automatic time to live or a job with a condition on the clustering column. For one time: if the rows are concentrated in certain files (old dates), `DELETE` removes complete files and is nearly free. If they are spread over all files, `DELETE` marks them with deletion vectors, and the files must still be rewritten later. Then a new table with the 70% can be cheaper, because you write each file once and get a new clustering. The cost of the second way: history, grants and streams must be moved. Work in parts, for example per month, so that you can stop and continue.
## Streaming and pipelines: questions 51 to 75

**51. (Medium) You start a stream without a trigger setting. What does it do, and what does it cost?**

On classic compute, the default is micro-batches without a pause: as soon as one ends, the next begins, even if only few rows are waiting. The latency is good. But the cluster is always on, many tiny files appear, and each batch lists the source, so storage transactions cost money too. Always set the trigger as a decision: `processingTime="1 minute"` for continuous needs, `availableNow` for scheduled runs, real-time mode for latency below a second. Serverless notebooks and jobs do not accept an endless trigger, so there the omission is an error at the start.

**52. (Hard) Which changes to a streaming query are possible with the same checkpoint?**

*Usually safe:* filters, new calculated columns, a different trigger or cluster. *Not possible for stateful parts:* another grouping key or window length, another aggregation, another join type or key, adding or removing a stateful operator. The state on disk no longer fits the plan. *Dangerous without an error:* another source, topic or target with the old checkpoint. Before a release I classify the change. If it needs a new checkpoint, I plan it like a migration: start a second stream with its own checkpoint and target, from a known offset, compare, and switch.

**53. (Hard) Why is RocksDB used as the state store?**

The original store kept all state in the memory of the JVM. Millions of keys then cause long garbage collection pauses. RocksDB keeps the state in native memory and on the local disk, so it can grow far beyond the heap. It is the default since Databricks Runtime 17.3 LTS. With changelog checkpointing, only the changes are uploaded in each batch, instead of complete files. In existing jobs on older runtimes, check the setting: changing the provider needs a new checkpoint. The state still costs something, so its size remains my first metric for a stateful job.

**54. (Hard) A stream reads a Delta table. Someone runs an `UPDATE` on this table, and the stream fails. What are the choices?**

A streaming read expects appends. An update rewrites files, and the stream cannot tell old rows from new ones. Choices: (1) `skipChangeCommits`: ignore such commits. The change never reaches the target; right for a correction that does not matter there. (2) Read the change data feed and apply the changes with `MERGE` or `AUTO CDC`. This is right if the target must follow. (3) Use a materialized view if the target is an aggregate. The real question is a contract: is this table append-only or not? If it is, updates should not be allowed.

**55. (Medium) The first run of a new stream on three years of data fails or runs for days. What did you forget?**

A limit per batch. For the first batch, everything is "new". Set `maxFilesPerTrigger` or `maxBytesPerTrigger` (for Kafka `maxOffsetsPerTrigger`), so that the history is processed in portions and the progress is saved after each one. With `availableNow`, these limits are respected; the old `once` ignored them. Consider a separate way for the history: load it in batch, note the version or the offset, and start the stream from there. This is faster, and you can use a larger cluster only for this part.

**56. (Medium) In a join of a stream with a static Delta table: when does the stream see new rows of the table?**

For a Delta table, the newest version is read again at the start of each micro-batch. So a new product is visible from the next batch. Events that were processed before are not joined again. If the event arrives before its product, the join finds nothing: an inner join loses the row, a left join writes null for ever. Solutions: a left join and a later repair step; keep the join for a materialized view in gold; or a stream-stream join, if waiting is allowed. For other static sources, such as a file read, the plan can be fixed at the start of the query.

**57. (Medium) You change `startingOffsets` to `earliest` and restart, but nothing is read again. Why?**

`startingOffsets` is used only when a new checkpoint is created. Afterwards, the offsets in the checkpoint count. This is intended: otherwise each restart would lose or repeat data. To read again, use a new checkpoint, and make sure that the target can take repeated rows. The same applies to `startingVersion` for Delta and `includeExistingFiles` for Auto Loader. For a controlled replay, I prefer a separate batch job that reads an exact range of offsets from Kafka and merges it, while the normal stream continues.

**58. (Hard) What does `failOnDataLoss = false` really do? When would you set it?**

If the requested offsets no longer exist, because retention has deleted them, the stream normally stops. With `false`, it continues with the oldest available data and writes only a warning. So the setting does not avoid a loss, it hides it. For test topics this is fine. In production I keep `true` and treat the stop as an alarm: a gap exists, and someone must decide where the missing data comes from. The better protection is before it: retention clearly longer than the longest outage that you expect, for example a long weekend, and an alert on the age of the last processed offset.

**59. (Medium) Compare tumbling, sliding and session windows in cost.**

In a *tumbling* window, each event belongs to one window: one state row per key and window. In a *sliding* window of 60 minutes that moves every 5 minutes, each event belongs to 12 windows, so there is 12 times the state and work. A *session* window has a dynamic end. New events can merge two sessions, so the state is sorted and updated, and the watermark must be longer than the gap. If someone wants "the last hour, every minute", offer tumbling windows of one minute and add 60 of them when reading. That is much cheaper and gives the same result for sums and counts.

**60. (Hard) Ten streams write into the same Delta table. Good idea?**

Appends do not conflict with each other, so it is correct. The problems are practical: ten times the number of commits and small files, and ten checkpoints. Each writer needs its own checkpoint. If the streams run `MERGE`, conflicts are possible, and then either separate keys or one common writer is better. In a Lakeflow pipeline, the clean form is one streaming table with several append flows. Alternatively, `union` the sources in one query; but then one failing source stops all of them, and adding one later needs care with the checkpoint.

**61. (Hard) Your Kafka topic uses Avro with a schema registry. The producer adds a field. What happens in your stream?**

Avro distinguishes the writer's schema (ID in the message) from the reader's schema. `from_avro` with a registry fetches the writer's schema by ID and converts to the one you use. A new optional field does not break anything, but you do not see it until your reader's schema is renewed; depending on the settings, the query stops at the change so that a restart takes the new one. The rules of the registry decide what a producer may do. Ask for "backward compatible" at least. Keep the raw bytes in bronze, including the schema ID, so that you can decode them again when you need the new field for the past.

**62. (Medium) One message in the topic cannot be parsed. The stream fails, restarts and fails again. How do you design against it?**

This is a poison message. The offset does not move, because the batch never succeeds. Never parse in a way that throws. `from_json` returns null or fills the corrupt record column, `try_variant_get` and `try_cast` return null. Then send rows with an error into a quarantine table together with topic, partition, offset, raw text and reason. The main path continues. Two rules complete it: an alert if the quarantine share goes above a limit, because a new producer version can break *all* messages; and a tool to process repaired rows again.

**63. (Medium) How do you test a streaming job?**

In three levels. (1) The transformation is a function from DataFrame to DataFrame, so test it with batch data. (2) State and watermarks need a stream: write small files to a folder, run with `availableNow` after each file, and check the output after each step. The files define the batches, so late data can be tested in a repeatable way. (3) For recovery: stop the query in the middle, restart with the same checkpoint, and compare with an uninterrupted run. The third one is almost always missing in projects, and it is the property for which people choose Structured Streaming.

**64. (Hard) Which five numbers do you show on a dashboard for a stream?**

(1) *Lag*: the age of the newest processed event or the offsets behind the source; this is what users feel. (2) *Input rate against processing rate*: if input is higher for a long time, the lag grows. (3) *Duration of a batch* compared with the trigger. (4) *State size* and rows removed by the watermark. (5) *Rows dropped as late* and rows in quarantine. They come from `StreamingQueryProgress`, through a listener or from the pipeline event log. Alert on the first one. The others explain it. And put a check for "no progress at all" outside the stream, because a dead stream reports nothing.

**65. (Expert) After a year, you want more shuffle partitions for a stateful stream. You change the setting, and nothing happens. Why?**

For a stateful query, the number of partitions is stored in the checkpoint. Each partition has its own state store, and a key is assigned with a hash modulo the number. With another number, keys would look in the wrong store. So `spark.sql.shuffle.partitions` is ignored after the first start. Since Databricks Runtime 18 LTS there is a supported way: set `spark.sql.streaming.stateStore.partitions` and restart. The query then redistributes the state once and continues. It needs the RocksDB state store. On older runtimes, the only way is a new checkpoint with a replay of enough history. In both cases, choose the number for the volume in two years, not for the first day. A few empty partitions cost little.

**66. (Hard) Auto Loader: directory listing or file events?**

*Directory listing* needs no rights apart from reading, and is good for few files. With millions of files in the folder, each listing takes minutes and costs transactions. *File events* use notifications from storage, managed by Databricks on the external location, so a run asks only for new files. The older mode created a queue for each stream, and storage accounts limit the number of these subscriptions. Two facts for operation: the notification is not kept for ever, so a stream must run regularly, and a full listing from time to time finds everything that was missed. For a new external location, I activate file events from the beginning.

**67. (Medium) The landing folder has grown to 40 million files. What do you do?**

Processed files have no value in this folder if bronze contains the raw data. Use `cloudFiles.cleanSource` to move or delete them after a retention time (30 days by default; for deletion it must be more than 7 days). Or use a lifecycle rule of the storage account that moves them to a cheaper tier. Check first: does another process read the folder, is it the only copy of the raw data, and does an erasure request reach it? Also ask the producer for fewer, larger files. Moving many files costs transactions, so doing it regularly is better than one large clean-up.

**68. (Hard) How do you bring data from three regions into one streaming table in a pipeline, and later a fourth?**

Create the table once and define a flow per region with `@dp.append_flow(target="...")`. Each flow has its own checkpoint. So you can add a fourth without touching the other three, and without a full refresh. With `UNION ALL` in one query, a change of the sources changes the query, and the old progress may no longer fit. The same technique serves for a backfill: a flow with `once=True` loads the history beside the running flow. Keep the names of flows stable. A renamed flow is a new flow and reads everything again.

**69. (Medium) When would you split one pipeline into several?**

When parts have different needs: another schedule (hourly and daily), other owners, another sensitivity of data, or another risk (one part may need a full refresh). Also when updates fail in one part and block the rest. Reasons against it: inside one pipeline, the engine knows all dependencies and runs them in the right order; between pipelines, you must arrange this with a job. My rule is one pipeline per business domain and per freshness class, not one per table and not one for the company.

**70. (Expert) Your CDC source was reset, and the sequence numbers start again at 1. What does `AUTO CDC` do?**

It compares the new numbers with the highest one it has seen for the key. All new changes look old and are ignored. The pipeline is green and the target is frozen, which is the worst kind of error. Prevention: use a sequence that includes the generation of the source, for example `struct(epoch, lsn)`, and raise `epoch` at each reset. Detection: alert if the source delivers changes but the target does not change, and compare counts daily. Repair: a full refresh of the target from a new snapshot, or, if history must stay, load the old history first and then the new changes with a higher epoch.

**71. (Hard) How do you send results of a pipeline back to Kafka or Event Hubs?**

With a sink: `dp.create_sink(name=..., format="kafka", options={...})` and an append flow that writes to it. The data needs a `value` column, and a `key` if order per entity matters. A few points to say in the interview: delivery is at least once, so consumers must remove duplicates by an event ID; expectations do not apply to a sink, so check the data in the table before; and a full refresh would send everything again. So I first write a table and stream the sink from it. Then I have a record of what was sent, and a repair does not need to touch the sink.

**72. (Expert) Since yesterday, a windowed stream has been dropping nearly all events as late. No code changed. What do you suspect?**

An event with a time in the future. The watermark follows the *highest* event time. If one phone with a wrong clock sends the year 2027, the watermark jumps, and all normal events are too late. The watermark never goes back, also not after a restart, because it is in the checkpoint. Look for `max(event_ts)` in bronze. Prevention: filter or limit before `withWatermark`: `event_ts <= current_timestamp() + INTERVAL 10 MINUTES`, and send the rest to quarantine. Repair: a new checkpoint and a replay from bronze. This question separates people who have operated streams from people who have read about them.

**73. (Hard) Each event must be enriched by a call to an external API with 100 requests per second. How do you build this?**

First I try to avoid it: can the provider deliver a table or a daily file? If not: remove duplicate keys per batch, look in a cache table first, and call only for the rest. Use `foreachPartition` or `mapInPandas` with a connection per partition and a limit per task: with 8 tasks, 12 requests per second each. Results go to the cache table with the time and the status. Failures get retries with growing pauses and then a status "open"; they do not stop the stream. Then the lag of the stream depends on the API, so I separate it: a fast stream without enrichment, and a second one that adds the information later.

**74. (Medium) What does the *full refresh* button do to a table that has received manual corrections?**

It deletes the content and calculates it again from the source. All corrections made directly in the table are lost, and the same applies to rows whose source is gone. So never correct data by hand in a pipeline table. Put corrections into their own table (`order_id`, old value, new value, reason, person, date), and make this table an input. Then the pipeline is reproducible, and an auditor can see each correction. For tables that must never be refreshed fully, set `pipelines.reset.allowed = false`.

**75. (Hard) A streaming job has been stopped for three weeks. What do you check before you start it again?**

(1) Does the source still have the data? Kafka retention, the retention of the Delta source, notifications of Auto Loader. (2) Is the first batch limited? Otherwise it takes three weeks at once. (3) Which watermark is in the checkpoint? Old events after the restart are not late, but if you mix sources, some can be. (4) Has a schema or a target changed? (5) Which effects do consumers expect? Do not send 200,000 old alerts. I start with a larger cluster and a separate view on the lag, and I switch off external notifications until it has caught up.

## Unity Catalog and security: questions 76 to 95

**76. (Medium) Owner, `MANAGE` and `ALL PRIVILEGES`: who can do what?**

The *owner* can do everything with the object, including granting and dropping. There is exactly one owner, a user, a service principal or a group. `MANAGE` allows granting, changing the owner and dropping, without being the owner; it does not automatically include `SELECT`. `ALL PRIVILEGES` includes the usage rights at the time of the check, but not `MANAGE`, `EXTERNAL USE LOCATION` and `EXTERNAL USE SCHEMA`. In production, a group should own each object. If a person owns it and leaves, nobody except an administrator can change the rights.

**77. (Medium) Users complain that they cannot find data that exists. How do you help without opening the data?**

Grant `BROWSE` on the catalog. Then people see names, comments, columns and lineage in Catalog Explorer and can request access, but they cannot read a single row. This turns "there is no data about X" into "ask team Y". It only helps if tables have comments and a responsible group. Check two things before: that table and column names contain nothing confidential, such as the name of a planned acquisition, and that the request process has an answer time. Otherwise people find the data and still make a copy by another way.

**78. (Hard) An auditor asks, "Who can read table X today, and who could on 1 June?"**

*Today:* `SHOW GRANTS ON TABLE` shows direct rights, but inherited rights come from the schema and the catalog. `information_schema.table_privileges` shows both, with `inherited_from`. Then resolve the groups, because the answer "group analysts" is not enough. Add the owners and administrators. *On 1 June:* privileges have no time travel. Reconstruct it from the grants in `system.access.audit`, or better, from the Git history if grants are managed as code. Group membership at that time is in Entra ID. This is the argument for grants as code: an audit becomes a `git show`.

**79. (Hard) User A has rights on a view but not on the table behind it. When does this work, and when not?**

In Unity Catalog, a view reads its tables with the rights of the *view owner*. So user A needs only rights on the view (plus catalog and schema usage). It works on SQL warehouses, serverless and standard compute. On dedicated compute, it depends on fine-grained access through serverless filtering; older configurations needed rights on the base table. Pitfall: if the owner of the view loses their rights or leaves, the view breaks for everybody. And functions such as `is_account_group_member()` in the view look at the *user*, not at the owner. That is what makes dynamic views possible.

**80. (Medium) What belongs in a volume and what in a table?**

A volume manages access to *files*: PDFs, images, landing files, libraries, model files, exports. A table manages *rows and columns*. Rights on a volume are `READ VOLUME` and `WRITE VOLUME`, for the complete volume; there are no row filters. So personal data in a CSV file in a volume is protected less than in a table. Rule: files arrive in a volume that only the ingestion identity can read, and analysts work with tables. Never write a Delta table by path into a volume and give people the path: such a table has no rights at column level, no lineage at table level and no statistics service.

**81. (Hard) Why can you not create an external table inside the storage path of another table?**

Unity Catalog issues temporary credentials for a *path*. If two objects overlapped, a right on one of them would give access to the files of the other. So paths of tables and volumes must not overlap, and the managed storage of a catalog must not contain external tables. In migrations from the Hive metastore, this is a frequent error: nested folders such as `/sales/` and `/sales/2024/`, both registered as tables. Clean it up before the migration: list all locations, sort them and find each path that is the prefix of another.

**82. (Medium) Which groups do you use for grants, and how should they get their members?**

Account groups that come from Microsoft Entra ID, through automatic identity management or SCIM. Workspace-local groups cannot receive Unity Catalog rights. Separate two kinds: *role groups* in Entra, such as `dept-finance-analysts`, and the rights that you grant to them. Do not grant to individuals, not even "for a short time". Check what happens when a person changes the department: membership in Entra changes, and the rights follow without a ticket in Databricks. Nested groups are possible, but keep them flat. Three levels of nesting make each audit question a research project.

**83. (Medium) The person who created the nightly jobs leaves the company. On Monday, all jobs fail. What was missing?**

The jobs ran with this person's identity. When the account is deactivated, the identity has no rights any more. Correct: jobs and pipelines run as a *service principal* (`run_as`), tables belong to a group, and deployment happens through CI/CD and not from a personal account. To find the next cases: `system.lakeflow.jobs` shows the run-as identity, and `information_schema` shows the owners. Make a list of all personal identities in production and work through it. Also look for personal access tokens in external tools, because they die in the same moment.

**84. (Hard) After a row filter was added, a dashboard needs 40 seconds instead of 4. Why, and what do you do?**

The filter function runs for each query. If it contains a subquery on a large mapping table, this becomes a join in every query. If it uses a Python function, Photon cannot process it. If it hides the filter column in an expression, files can no longer be skipped. Improve it in this order: write it in simple SQL; compare the raw column with values; keep the mapping table small; put the check for the unrestricted group first; and cluster the table by the filter column. Then measure with the identity of a restricted user, not as administrator, because the administrator often takes the short way.

**85. (Expert) A column is masked. Can a user still find out its values?**

Possibly. A mask changes the output for the user, and also the value that is used in their filters and joins, so `WHERE email = 'asha@…'` compares with the masked value. But other ways remain: a second table with the same data without a tag; a derived column, such as a hash without a secret; small groups, for example the only customer in a small city; and people with rights on the raw files in a volume. A mask also changes joins: two people with the same mask `***` suddenly match. So tests must include "what does a curious analyst see", and joins should use a pseudonymous key instead of the masked column.

**86. (Hard) Lineage does not show a dependency that you know exists. Name possible reasons.**

Lineage is recorded when queries run through Unity Catalog. It is missing if the access goes by path instead of by table name, if an external tool writes the files, if data leaves the platform and returns (a CSV by email), if the workspace is attached to another metastore, or if the query ran longer ago than the stored period. A user also sees only objects for which they have at least `BROWSE`. So lineage is a very good start for an impact analysis, but it is no proof of absence. Before I drop a table, I look at lineage *and* at the audit log for reads by path, and then I remove the rights for two weeks before I delete anything.

**87. (Medium) Storage credential, service credential, connection: what is the difference?**

A *storage credential* contains an identity for cloud storage. External locations use it. A *service credential* contains an identity for other cloud services, such as Event Hubs, Key Vault or a language service; code requests it by name and never sees a secret. A *connection* contains the address and login for an external database or a SaaS product. Federation and Lakeflow Connect use it. All three are objects in Unity Catalog with rights and an audit trail. The common idea: the secret belongs to the platform, and people receive the right to *use* it, not to read it.

**88. (Medium) A team cannot install a JAR on standard compute. Is this a bug?**

No, it is protection. On standard compute, several users share the machines, and a JAR or an init script runs with far-reaching rights. An administrator must therefore put it on the allowlist of the metastore, by path or Maven coordinates. The path should be a volume in which only a few people may write, otherwise the list is worth nothing. Python packages from PyPI do not need this, because Python code of the user is isolated. If a team needs special libraries often, dedicated compute for this team, or a job with its own environment, is the cleaner solution.

**89. (Hard) One metastore per region is the rule. How do you still separate two subsidiaries strictly?**

With catalogs as borders: (1) own catalogs with their own managed storage in separate storage accounts, and a different key if needed; (2) catalog binding, so that a catalog is visible only in certain workspaces; (3) separate workspaces with separate networks; (4) ownership by groups of the subsidiary, and no metastore administrator for the daily work; (5) separate billing tags. Say openly what remains shared: the account, the region and the account administrators. If even that is not allowed, for example by law, you need two Databricks accounts, and then you exchange data with OpenSharing.

**90. (Medium) A colleague says: "Secrets are safe, because Databricks replaces them with `[REDACTED]`."**

The replacement only prevents accidents. Whoever has `READ` on the scope can print the value with spaces between the characters, or send it to a server. So the protection is the right on the scope, not the hidden output. Consequences: one scope per application, only the service principal of the job may read it, people do not. Better still, avoid the secret: managed identities, service credentials and OAuth federation have no long-lived value that could be stolen. If a secret must exist, plan how you change it before you need to.

**91. (Hard) A bank requires its own keys. What does that mean in Azure Databricks?**

There are separate places. *Managed services* in the control plane: notebooks, queries, secrets, dashboards. *Managed disks* of the cluster VMs. *Workspace storage account*. And your own ADLS accounts, which you configure in Azure Storage, not in Databricks. The keys are in your Key Vault. If you remove access to the key, the service can no longer read the data, and this is the purpose. It is also the greatest risk: a deleted or expired key makes the platform unusable. So use soft delete and purge protection, alerts on expiry, and a written process. I also ask which threat the bank has in mind, because encryption with your own key does not protect against a user with too many rights.

**92. (Hard) How do you prevent an employee from taking data out of the platform?**

You cannot prevent it completely, but you can make it hard and visible. *Exit through the browser:* switch off or limit downloads of results and notebooks and the clipboard. *Exit through the network:* restrict outbound traffic: serverless egress control with an allowlist, and a firewall with rules for classic compute. *Exit through storage:* rights to write only to known external locations. *Exit through sharing:* few people may create shares, recipients and dashboards for external users. *Detection:* audit logs for large downloads and unusual queries. And the most effective measure is the boring one: fewer people with access to raw personal data.

**93. (Medium) A developer needs production data to find an error. What do you offer?**

In this order: (1) the metadata: query profile, counts, schema and the ID of the bad row are often enough. (2) A masked view of the production data, read-only, from the development workspace. (3) Generated data with the same error. (4) Time-limited access to a certain table, with a ticket, a group that expires, and an entry in the audit log. Never a copy of production in development, because it has no masking, nobody deletes it, and an erasure request does not reach it. If this happens often, the question is why the logs do not contain enough to find errors.

**94. (Expert) An external Spark cluster shall write into your managed tables. Is that possible, and what do you consider?**

Yes, through the open interfaces of Unity Catalog: the Unity REST API for Delta clients, the Iceberg REST catalog for Iceberg clients. The catalog issues a short-lived credential for exactly this table, if external access is switched on for the metastore and the principal has `EXTERNAL USE SCHEMA` and the normal rights. Consider: which operations and table features does this client support; who optimises the table; what happens to row filters and masks (check the current state of the documentation for the engine); and is the client's network allowed? Never give the external engine the storage key and the path: it would then bypass all rights and could damage the table.

**95. (Hard) What is "break-glass" access, and how do you organise it?**

In an emergency at night, someone needs more rights than in daily work, for example to repair production by hand. Without a planned way, people keep permanent administrator rights "just in case". The planned way: an empty group with the necessary rights; membership through Entra Privileged Identity Management for two hours, with a reason and a second person; an alert to the security team when it is activated; and a review on the next day with the audit log. The review must have a result: each use shows either an error in the platform or a missing tool. If the group is used every week, it is not an emergency but a missing feature.

## Azure: questions 96 to 105

**96. (Hard) To save money, a colleague moves files older than 90 days in the storage account to the archive tier. What happens to the Delta tables?**

Queries that need an archived file fail, because reading takes hours of preparation. And "90 days old" is the age of the *file*, not of the data: `OPTIMIZE` creates new files with old data, and old files can contain rows that are still current. Lifecycle rules for access tiers know nothing about tables. *Cool* or *cold* work for reading, but cost more per read. If you want to use the archive tier, Databricks has archival support with a table property (`delta.timeUntilArchived`) that must agree with the lifecycle rule; queries that need archived files then fail with a clear error, and others skip them. Usually deleting what nobody needs saves more.

**97. (Medium) What is the hierarchical namespace in ADLS Gen2, and why does it matter for Spark?**

It provides real directories. Renaming or deleting a folder is one operation, and rights can be set per folder. In flat blob storage, a "folder" is only part of the name, and a rename copies each object. Old Hadoop jobs depended on fast renames at commit. Delta depends less on it, because it commits through the log. It is still required for Unity Catalog storage. You choose it when you create the account; converting later is possible but has conditions. Also check that a new account does not have versioning or soft delete switched on by a policy without anybody having calculated the cost.

**98. (Medium) Clusters do not start, with the message "quota exceeded". What do you do now, and what later?**

Azure limits vCPUs per region and VM family for each subscription. *Now:* choose another VM family with a free quota, use a smaller cluster, move jobs to serverless, or end clusters that nobody needs. *Later:* request a higher quota (this can take days, so not at the go-live), use flexible node types so that Databricks may choose alternatives, distribute teams over subscriptions, and alert at 80% of the quota. Distinguish it from "no capacity in the region": there, your quota is sufficient, but Azure has no machines. A higher quota does not help, but another family, zone or region does.

**99. (Hard) How do you size Event Hubs for 40 MB per second with peaks of 100?**

One throughput unit (Standard tier) allows 1 MB or 1,000 events per second in, and 2 MB per second out. 100 MB per second needs 100 units, more than a Standard namespace offers by default, so I look at Premium or Dedicated. Then partitions: they are the upper limit of parallel readers, and in the Standard tier you cannot increase them later. Choose at least the number of cores that shall read. Count the readers: outbound capacity is shared by all consumers. And check the size of the events: 1,000 events of 200 bytes use a complete unit for only 0.2 MB, so batching at the producer saves a lot of money.

**100. (Hard) The bill for the storage account shows more "transactions" than "capacity". What causes this with Databricks?**

Each file listing, each read and each write costs. Typical causes: streams with a trigger of a few seconds that list folders; millions of small files, each with several read operations; soft delete and versioning; diagnostic logs of the account itself; and tools that scan everything daily. Find the source with the storage logs (operation, folder, identity). Then act: longer triggers or `availableNow`, file events instead of listing, larger files, fewer checkpoints in the same account. This cost does not appear in any DBU report, so a cost analysis that looks only at system tables misses it.

**101. (Medium) How does Azure Data Factory start a Databricks job without a token?**

The managed identity of the Data Factory is added to Databricks as a service principal and receives the right to run the job (`CAN MANAGE RUN`). In the linked service, you choose "managed identity" instead of an access token. Then there is no secret that expires. Prefer the activity that starts a *job* to the one that starts a notebook: with a job, compute, retries and parameters are defined in your bundle, and Data Factory only says "start" and waits for the result. Pass a run ID in both directions, so that you can connect the logs of both systems.

**102. (Expert) Your private endpoint exists, but the cluster still reaches the public address of the storage account. Why?**

It is nearly always DNS. The private endpoint creates a private IP, but the name `account.dfs.core.windows.net` must resolve to it. This needs the private DNS zone `privatelink.dfs.core.windows.net`, linked to the VNet of the workspace or to the hub in which your DNS servers are. In a hub-and-spoke network, this link is often missing. Test from a notebook with `nslookup`. Two more traps: `dfs` and `blob` are different endpoints, and some tools use both; and for serverless compute, your VNet is not relevant at all: there, private endpoints are created through the network connectivity configuration and approved on the storage account.

**103. (Medium) Secret scope in Databricks or backed by Azure Key Vault?**

*Key Vault scope:* the values stay in Key Vault, with rotation, logging and rights for all systems of the company. It is read-only from Databricks. The limit: the scope has access to the *complete* vault, so everyone with `READ` on the scope can read each secret in it. So one vault per application. *Databricks scope:* simple, with rights per scope, but you must rotate it yourself. For Azure projects, I choose Key Vault, or a Unity Catalog service credential, which gives access to the vault or directly to the target service without any stored secret.

**104. (Hard) Microsoft Fabric is already in the company. How can both work on one copy of the data?**

Fabric can mirror a Unity Catalog: the metadata appears in OneLake, the data stays in your storage as Delta files, and Power BI can read them. In the other direction, Databricks can query OneLake through federation. So no copy is needed for reading. The hard questions are elsewhere: which system *writes* a table (exactly one), where are the rights defined, and do row filters apply on both sides? Rights in Unity Catalog do not automatically apply to a user in Fabric. My proposal is usually: engineering and governance in Databricks, reports in Power BI, and a written rule for the owner of each gold table.

**105. (Medium) Which redundancy do you choose for the storage account: LRS, ZRS or GRS?**

*LRS* keeps three copies in one data centre, *ZRS* in three zones of a region, *GRS* also asynchronously in a second region. For production tables, I take ZRS: an outage of one data centre does not stop you, and the additional price is moderate. GRS is not a complete recovery plan: the copy is asynchronous, the order of files is not guaranteed, so a table in the second region can be inconsistent; and accidental deletion is copied too. For important tables, use a deep clone or managed disaster recovery instead. For development, LRS is enough. Decide per account, not for the company.
## Performance and cost: questions 106 to 120

**106. (Medium) You open a query profile for the first time. Which three things do you look at?**

(1) *Time*: how much was waiting in the queue, how much was planning and how much was execution. If the query waited, the SQL is not the problem. (2) *Bytes read and files pruned* at the scans: if 98% of the files are read and the result has ten rows, the layout does not fit the filter. (3) The *operator with the most time*, and its rows in and out: a join whose output is 50 times larger than its input is a wrong or missing key. Only then do I look at spill and details. With this order, you explain nine out of ten slow queries in five minutes.

**107. (Hard) A query reads 2 TB and returns 100 rows. Its author says, "But I have a `LIMIT 100`." Explain.**

`LIMIT` helps only if the engine can stop early. `SELECT * FROM t LIMIT 100` reads a few files. As soon as there is an `ORDER BY`, a `GROUP BY` or a window before it, all rows must be read and compared first. With `ORDER BY ts DESC LIMIT 100`, clustering by `ts` helps, because the engine can start with the newest files and skip the rest. Otherwise, a filter on the clustering column is the solution. In the same discussion I look at `SELECT *`: in a columnar format, selecting 8 of 200 columns can reduce the bytes read by more than 90%.

**108. (Hard) Disk cache, Spark cache, query result cache: explain the differences.**

The *result cache* returns the finished result if the same query runs again and the tables have not changed. It costs nothing and is available in SQL warehouses. The *disk cache* keeps copies of Parquet data on the local SSDs in a fast format; it is automatic, checks whether files are current, and helps for *different* queries on the same data. The *Spark cache* is requested by your code, keeps the result of a transformation, occupies memory of the executors and can be out of date. For tables, prefer the first two. The Spark cache is for an expensive intermediate result within one job. When you compare speeds, note which caches were warm.

**109. (Expert) A cluster with autoscaling from 2 to 20 workers is slower than a fixed cluster with 10. Why?**

New VMs take minutes. A job of 15 minutes is half over when they arrive. The first stages run on 2 workers, and their shuffle data is concentrated there. When scaling down, a worker with shuffle data can only leave if this data is moved or no longer needed. Autoscaling is good for changing load over hours, such as shared clusters or long pipelines, not for short jobs with a known size. For those, choose a fixed size from measurements, or serverless, which scales with less delay. For streams, classic autoscaling was never a good fit; pipelines have their own enhanced autoscaling.

**110. (Medium) Which VM family do you choose: memory-optimised, compute-optimised or with local SSDs?**

It depends on the limit of the slowest stage. *Much shuffle and spill:* machines with fast local disks and more memory per core. *CPU at 100%, little memory, for example parsing JSON or streaming without state:* compute-optimised. *Repeated reads of the same tables:* local SSDs for the disk cache. *Large joins and aggregations:* memory-optimised. Start with a general type with local disk, measure CPU, memory and disk, and change one thing. Many small or few large machines? For the same number of cores, fewer large ones reduce the network traffic, many small ones reduce the effect of a lost node. Compare the price per *completed job*, not per hour.

**111. (Hard) Photon costs more DBUs per hour. How do you decide whether it is worth it?**

Calculate the break-even. The total price per hour consists of the VM and the DBUs. Example with assumed prices: VM 1.00 per hour, DBU part 0.60 without and 1.20 with Photon. Then an hour costs 1.60 or 2.20, a factor of 1.375. So Photon is cheaper if the job runs at least 1.375 times faster, that is, if the time falls by at least 27%. Joins and aggregations on large Delta tables usually reach this. A job that waits for an API or spends its time in Python functions does not. The answer is a test with the same data, and a second benefit counts too: an earlier end can be worth money.

**112. (Medium) Are cluster pools still useful?**

A pool keeps idle VMs ready, so that clusters start faster. You pay Azure for the idle VMs, but no DBUs. This is useful for many short classic jobs one after another, if you cannot use serverless because of the network or libraries. For most new jobs, serverless solves the same problem without idle cost. If a company has pools, look at the utilisation: a pool with ten idle machines day and night is an expensive habit. An alternative for a chain of tasks: one job cluster shared by all tasks of the job.

**113. (Hard) When is spot capacity a bad idea?**

When losing a node costs more than the discount saves. Bad: the driver (its loss ends the job), long shuffles (lost data must be calculated again), streams with a latency promise, jobs with a hard deadline, and small clusters, where one node is a third of the capacity. Good: large stages without much shuffle, development, and backfills without a deadline. A practical mix: the driver and a base of workers on demand, the rest spot, with fallback to on-demand. And measure it: if a job needs 30% longer because of repetitions, a 60% discount on the VM part only may be nearly gone.

**114. (Medium) Serverless jobs have two performance modes. How do you choose?**

The *performance-optimised* mode is the default for jobs and starts quickly. The *standard* mode needs typically 4 to 6 minutes to start, uses fewer DBUs and costs less. So a nightly job that must be finished by 7 can run in standard mode. A job that runs every five minutes or for which a person waits needs the optimised mode. The mistake in companies is not choosing: hundreds of nightly jobs run in the fast mode because nobody has changed the default. That is an easy saving, and you can set it in the bundle for a complete target (`performance_target: STANDARD`).

**115. (Hard) Two tables are joined by `customer_id`. In one it is `STRING`, in the other `BIGINT`. What goes wrong?**

One side is cast implicitly. Correctness first: `'007'` and `7` become equal, and with ANSI mode a value such as `'N/A'` raises an error. Then performance: the cast column has no usable file statistics, so runtime filters and pruning do not work, clustering has no effect, and comparing text is slower than comparing numbers. Repair it at the source: one type for each key, defined in silver. If you may not change the table, cast the *small* side to the type of the large one. In a code review, I look at the types of join keys first, because this error is invisible in the result.

**116. (Hard) You want to prove that liquid clustering makes a query faster. How do you measure fairly?**

Same data, same compute, one change. Make a copy with clustering and one without, both optimised, so that you do not compare "clustered" with "10,000 small files". Use five to ten *real* queries from the query history, not only the one that fits. Switch the result cache off, and treat the disk cache equally: either all runs cold or all warm. Run each at least five times and compare the medians. In addition to time, compare bytes and files read, because these numbers do not depend on the load of the cluster. Also measure the price: how much longer does writing take? I also report the queries that became slower.

**117. (Medium) Should an aggregate be stored, or calculated for each query?**

Compare the costs. Storing: cost of the refresh × number of refreshes, plus the effort of another table. Calculating: cost of a query × number of queries. Example: a query reads 200 GB, 500 times a day, and the data changes once a day. Storing wins clearly. If the same query runs twice a week, not. Then the soft reasons: a stored aggregate gives everybody the same number, but only answers the questions that you planned. A metric view keeps the definition central and leaves the grain open; with materialisation, you can get both. I start without storing, and look at the query history after a month.

**118. (Medium) A table with 2,000 columns: what problems do you expect?**

Reading few columns is fine, because Parquet is columnar. The problems are elsewhere: writing needs memory for each open column; the footers of the files are large, so opening files is slow; statistics exist only for some columns; plans and generated code become very large; each `SELECT *` is a disaster; and nobody understands the table. Such tables often come from "one feature per column". Better: separate groups of columns by topic with the same key, put rare attributes into a `VARIANT` or a map, and use a narrow table (entity, feature, value, time) if new features appear daily.

**119. (Hard) A fact table is filtered by date and joined by customer. How do you choose the clustering keys?**

Look at the real queries: how often is which column used in a filter, and how selective is it? If nearly every query has a date range, the date comes first in my thinking, although the order of the keys does not matter in liquid clustering. The customer helps only if queries select *few* customers; for a join of all customers, all files are read anyway. Two keys divide the locality: each file covers a range in both. For a small table (some 100 GB), one or two keys are enough. If you are not sure, use `CLUSTER BY AUTO` for a managed table: Databricks chooses based on the history and changes it when the queries change.

**120. (Medium) What are three signs that a slow job does *not* need tuning?**

(1) Nobody waits for it: it ends at 3, and the first reader comes at 8. (2) It costs less than an hour of an engineer per year. (3) It will be replaced next quarter. A fourth one: it is slow because the source delivers late. Tuning is an investment. I sort jobs by yearly cost and by missed deadlines, and work from the top. It shows seniority to say: "This job takes 40 minutes, that is acceptable, and here are two jobs that deserve the time." Write down the decision, so that the discussion does not start again next month.

## Machine learning, generative AI and BI: questions 121 to 130

**121. (Medium) How do you apply a registered model to 500 million rows each night?**

Load it as a Spark function: `mlflow.pyfunc.spark_udf(spark, "models:/catalog.schema.model@champion")`, and use it in a `select`. Each executor loads the model once, and pandas batches go through it. Check: does the environment of the model fit the runtime, does the model fit into the memory of a worker, and are the features ready in a table, calculated in the same way as for training? Write the version of the model and the time into the result. Do not send 500 million single requests to a serving endpoint: that is for online use. For language models, `ai_query` in batch mode is the counterpart.

**122. (Medium) A fraud model has 99.8% accuracy. Is that good?**

If 0.2% of the payments are fraud, a model that always says "no fraud" also has 99.8%. For rare classes, accuracy says nothing. Look at *precision* (how many of the alarms are real?) and *recall* (how much of the fraud do we find?), and at the money behind it: a missed fraud costs the amount, a false alarm annoys a good customer and costs working time. The threshold is therefore a business decision, not a technical one. As a data engineer, I also ask how the labels were created: fraud that nobody noticed is labelled as "good" in the training data.

**123. (Hard) How do you release a new model version without a risk?**

In steps. (1) *Offline:* better than the current one on data from after the training period, and in important groups too, not only on average. (2) *Shadow:* the new model receives real requests, but its answer is only stored. This tests latency, errors and differences. (3) *Part of the traffic:* the serving endpoint divides requests, for example 5%, then 25%. Fix the assignment per customer, so that a person does not switch between models. (4) *All*, with the old version still ready. Define before the start which number leads to a stop. Going back is then a change of the alias or of the traffic share, not a new deployment.

**124. (Hard) A better embedding model is available. What does the change mean for your search index?**

Vectors of different models are not comparable, also if they have the same length. So *all* documents must be embedded again, and the queries must use the new model in the same moment. Plan: create a second index beside the first; calculate cost and time for all chunks before; compare both with your evaluation set (recall@k); switch the application by configuration; keep the old index for some days. Store the name and version of the model with each vector table. And ask first whether better chunks, filters or reranking would bring more, because these are cheaper to change.

**125. (Hard) How do you prevent an assistant from quoting documents that a user may not read?**

The check must happen *before* the model sees the text. Store with each chunk which groups may read the document, take the groups of the signed-in user from the identity system (not from the request), and filter in the search. Prompt instructions such as "do not reveal confidential content" are no protection. Then the details that are often forgotten: rights change, so synchronise them regularly; caches of answers must be separate per right; logs of prompts contain the text and need the same protection; and summaries can combine two harmless documents into something sensitive. Test it with a user without rights and with questions that only the secret document can answer.

**126. (Medium) An LLM shall extract the invoice number and the amount. How do you make the output usable for a table?**

Demand a fixed structure: `ai_extract`, or `ai_query` with a JSON schema as the response format. Then treat the result like any external source: cast with `try_cast`, check rules (is the amount positive? does the invoice number fit the pattern? does the sum of the lines equal the total?), and send failures to quarantine or to a person. Store the raw answer, the version of the model and the prompt, and the document ID. Measure per *field* on some hundred checked documents: "97% for the number, 88% for the amount" is a useful statement; "works well" is not. The rule about the sum finds more errors than any better prompt.

**127. (Hard) Estimate the cost of classifying 10 million tickets with an LLM before you do it.**

Tokens are the unit. Assume 150 tokens per ticket, 250 for the instruction and 10 for the answer. Input: 10 million × 400 = 4 billion tokens; output: 100 million. With an assumed price of 0.10 per million input tokens and 0.40 per million output tokens: 400 + 40 = 440 in total. The instruction is the largest part, so shorten it or process several tickets per request. Then compare: a small classical model, trained on 5,000 tickets labelled by the LLM, costs almost nothing per ticket. Run 1,000 tickets first and read the real consumption from the billing table. Always say that your prices are assumptions, and check the current list.

**128. (Medium) Genie gives a wrong number for "sales last month". How do you find the cause?**

Look at the generated SQL; it is shown with the answer. Typical causes: "sales" is not defined, so it took the gross amount or included cancelled orders; "last month" was understood as the last 30 days; two tables have a similar name; or a join multiplies rows. The repair belongs in the *knowledge*, not in the question: a metric view with one measure "Net Revenue", clear comments and synonyms, an example query for this question, and fewer tables. Add the question to a set of test questions that you run after each change. If you cannot write the correct SQL yourself, the definition is the problem and not the AI.

**129. (Hard) You publish a dashboard with embedded credentials. What does this mean for security?**

All viewers see the data with the rights of the *publisher*. Row filters and masks are then evaluated for the publisher, not for the viewer. That is practical for a management report with the same numbers for everyone, and wrong if each region may see only its own data. With individual credentials, each viewer needs their own rights on the tables and on the warehouse, and the filters work per person. I decide this per dashboard, write it into the description, and let a restricted test user open it before it is shared. If a service principal publishes, give it only the rights that this dashboard needs.

**130. (Medium) A model uses "number of orders in the last 7 days". How fresh must this feature be?**

Ask how fast it changes and how much the prediction depends on it. For a churn model with weekly decisions, a daily calculation is enough. For fraud detection, the last ten minutes are decisive, so you need a streaming feature. Measure it: calculate the model quality once with features that are an hour old and once with a day. If there is no difference, choose the cheap version. The time used in training must be the same: if the feature is a day old in production, but was exact in training, the model learned something that it will never see. Write the maximum age into the definition of the feature, and alert when it is older.

## Production scenarios: questions 131 to 150

**131. (Hard) After a retry of a failed job, yesterday's orders appear twice. How do you repair it, and how do you prevent it?**

*Contain:* stop consumers or mark the day as "under review". *Prove:* compare the number of rows with the number of different `order_id` values, and look into the table history: two append commits with the same day. *Repair:* if nothing came after it, `RESTORE` to the version before the second append; otherwise delete and load the day again with `REPLACE WHERE`, and let the dependent tables follow. *Prevent:* the write was an append in a job with retries. Use a replacement of the day or a `MERGE` by key. Add a test that runs the job twice and compares, and a uniqueness check at the end. The retry was right; the write was not able to stand it.

**132. (Hard) After a runtime upgrade, a job takes twice as long. The code is the same. What do you do?**

First back to the old version, if the deadline is at risk: this is one line in the bundle. Then compare systematically. Put the two query profiles next to each other: is another join strategy chosen, is Photon used in fewer operators, are more files read? Look at the release notes for changed defaults, such as ANSI mode or optimised writes. Check libraries: a package without a ready-made version for the new Python may be slower. Change one setting at a time until the times are equal, and keep a minimal example for a support ticket. For the next time: run the ten most expensive jobs with the new version in parallel before you upgrade everything.

**133. (Medium) The source team changes `amount` from rupees to paise. All checks are green, but the revenue is 100 times higher. Whose fault is it, and what do you change?**

The question about fault does not help; both sides lacked a contract. The type and the rules were satisfied: a positive number. Only a check of the *distribution* finds such a change, for example "today's median order is between 0.5 and 2 times the median of the last 28 days". I add this for the five most important measures. Then I agree on a contract with the source: unit in the column name or in the description (`amount_inr`), notice before changes, and a version. For the repair: find the first affected file, divide the rows from there on, and state the correction openly in the changelog of the table.

**134. (Medium) A job is green every night, but the table has not received a row for a week. How is this possible, and what is missing?**

The job does its work correctly with zero rows: the source path has changed, a filter fits nothing, the file arrives after the job, or the stream reads with an old checkpoint. "Successful" means only that nothing failed. What is missing is a statement about the *result*: a freshness check (newest event no older than 26 hours) and a volume check (at least 50% of the usual number for this weekday). They must run independently of the job, for example as an SQL alert, because a job that does not start cannot report anything. I also decide for each source whether zero rows are allowed, for example on a public holiday.

**135. (Hard) The daily revenue differs from the source system by a small amount each day. The monthly total is almost right. What do you suspect?**

A border between days. The source counts in Indian time, the lakehouse in UTC. Orders between midnight and 05:30 Indian time belong to the day before in UTC. Over a month, this cancels out, except at the beginning and the end. This is exactly the pattern "daily wrong, monthly nearly right". Proof: group the difference by hour. The repair is one definition: `to_date(from_utc_timestamp(order_ts, 'Asia/Kolkata')) AS business_date` in silver, documented and used everywhere. Look for `current_date()` in the code too, because it depends on the time zone of the session. Then calculate the history again, and tell finance before the numbers change.

**136. (Medium) Someone has dropped a production table. What now?**

A managed table in Unity Catalog can be brought back with `UNDROP TABLE`, normally within 7 days, including its data. For an external table, only the metadata was deleted; the files are still there, and you create the table again with the same path. Then check what does not return automatically or needs a check: grants, tags, streams that stopped, and dependent views. After the repair, the more important questions: why did a person have the right to drop a production table? Why was it not deployed by a service principal? Is there a list of the most important tables with their recovery method, and when was it last tested?

**137. (Medium) An `UPDATE` without `WHERE` has changed all rows. Ten minutes later, a regular job added new rows. How do you save both?**

`RESTORE` alone would remove the new rows too. Look at the history: version 41 is good, 42 is the wrong update, 43 the new load. Stop the writers first. Then either: restore to 41 and run the regular load of 43 again, if it is repeatable; or repair only the damaged column with a `MERGE` from the old version: `MERGE INTO t USING (SELECT id, price FROM t VERSION AS OF 41) o ON t.id = o.id WHEN MATCHED THEN UPDATE SET price = o.price`. Both are possible only while the old files exist, so make sure that no `VACUUM` runs. Finally, check the consumers that have already read version 42.

**138. (Hard) A personal access token was found in a public Git repository. What are your steps, in the right order?**

(1) *Revoke the token immediately.* Do not first discuss or clean the repository. Deleting the commit does not help, because copies exist. (2) *Check the use* in the audit log from the time of the commit: IP addresses, queries, downloads, new tokens or users. (3) *Report* it according to the incident process; personal data can start legal time limits. (4) *Repair* what depended on the token, with a service principal and OAuth federation. (5) *Prevent:* short lifetimes, no tokens for people in automation, a secret scanner in the repository and before each commit, and an IP access list. Do not blame the person publicly, otherwise the next one will hide it.

**139. (Medium) A job that normally takes 40 minutes runs every hour. Today it takes 90 minutes. What happens?**

It depends on `max_concurrent_runs`. With 1, the next run is skipped or waits in the queue. With more, two runs work on the same tables: conflicts in `MERGE`, double work, or, for an append, duplicates. My standard is 1, with a queue. The content of a run should then not depend on the start time, but on what is not yet processed: with checkpoints or a watermark table, a skipped run does not matter, because the next one takes over. Add an alert for the duration, for example at 50 minutes, so that you know before the overlap. And ask why today is different: the volume, the compute, or a lock?

**140. (Hard) You must recalculate two years of history while the daily job continues. How do you proceed?**

Separate both. The backfill writes to its own table or clearly limited days, on its own compute, so that it takes no resources from the daily job. Work in portions of a day or a week, controlled by a table with the status of each portion, so that you can stop and continue. Start with the newest data, because it is worth most. Use the same code with a date as parameter, never a copy. Test one portion, compare with the known totals, and extrapolate time and cost. At the end, switch over with `REPLACE WHERE` per portion or a changed view. Warn consumers: streams that read the table would see all the days as new data.

**141. (Medium) Storage has tripled in half a year, but the business has grown by 10%. Where do you look?**

First at the largest objects, not at the first idea. `DESCRIBE DETAIL` for all tables, compared with the size of the folders, shows old versions. Typical causes: predictive optimisation or `VACUUM` is off; a table is overwritten completely each day, so seven days of retention mean seven copies; someone has set retention to 365 days; soft delete in the storage account; copies in development and "backup" tables with a date in their name; and checkpoints or landing files that nobody deletes. Then assign an owner for each group, delete what has had no reader for 90 days, and set a limit with an alert per catalog, so that you notice it in the first month next time.

**142. (Hard) Every Monday at 8, ten jobs fail with "cloud provider launch failure". What do you do?**

The time is the hint: everybody starts at the same moment. All jobs request the same VM family together, and the quota or the regional capacity is not sufficient; or the subnet has no free IP addresses. The error text distinguishes these three. Short term: distribute the start times, use on-demand instead of spot, allow alternative VM types, retry with a pause. Long term: serverless for the many short jobs, one job cluster for several tasks, a higher quota, larger subnets. And question the schedule: "Monday 8:00" is often the time that someone typed once, and the reports are read at 10.

**143. (Hard) A stream restarts every five minutes with the same error. Which data is in danger, and what do you do first?**

Nothing is lost at first: the checkpoint does not move, and the source keeps the data. The danger is time: Kafka retention, old Delta versions and notifications have an end. So first calculate how long you have. Then stop the automatic restart, because it costs money and fills the log. Read the *first* error, not the last one. The usual groups: a bad message, a changed schema, missing rights, not enough memory for the state. For a bad message: move it to quarantine with a code change, not by deleting the checkpoint. Deleting the checkpoint is the reflex that turns a delay into duplicates or data loss.

**144. (Medium) Two teams need different versions of the same Python library. How do you organise this?**

Do not install libraries on a shared cluster. Each job defines its own environment: in serverless jobs through `environments` with fixed versions, in classic jobs through task libraries on job compute. In notebooks, `%pip install` applies only to the session of this notebook. Own code comes as a wheel with a version, from a private package index or a volume. Fix all versions, also indirect ones, with a lock file, otherwise Monday's build differs from Friday's. If a library conflicts with the runtime itself, for example another version of `pandas` or `protobuf`, look at the environment version before you fight with overrides.

**145. (Medium) You inherit a table that receives 40,000 small files per day. How do you proceed without risk?**

First find out who writes: `DESCRIBE HISTORY` shows the commits per hour and the job. Usually it is a stream with a trigger of a few seconds or a job with too many partitions. Repair the cause: a trigger of some minutes or optimised writes, after you have asked the consumers which latency they need. Then clean up the past: `OPTIMIZE` in portions, for example by date, at a time without `MERGE` jobs, and later `VACUUM`. For a managed table, check whether predictive optimisation is on. Compare the planning time and the files read by an important query before and after. This is the proof that the work was worth it.

**146. (Hard) A notebook shows 1,204 customers and the dashboard 1,187. Both "read the same table". How do you find the reason?**

Collect the exact SQL of both from the query history, and compare in this order. (1) *Identity:* the dashboard may use other credentials, and a row filter then removes 17 customers. (2) *Time:* cached or scheduled results are older; compare the table versions. (3) *Definition:* `COUNT(*)`, `COUNT(DISTINCT id)` or a filter on active ones. (4) *Object:* `kirana_dev` or `kirana_prod`, a view or a table. (5) *Parameters* such as a preset date in the dashboard. Then find the 17 rows with an anti join. Their common property explains the difference faster than any thinking. At the end, the correct definition belongs in one place: a metric view.

**147. (Medium) A supplier sends a file each day. Sometimes it arrives late, sometimes it is incomplete. How do you design the import?**

*When is it complete?* Agree on a sign: a second file at the end, a number of rows in the trailer, or a new name after the upload. Without a sign, half files will be read. *Late:* a file arrival trigger instead of a fixed time, and an alert if nothing has arrived by the agreed time. *Wrong:* load into bronze, check against the trailer and against normal values, and only then publish; the last good version stays visible, marked with its date. *Correction:* a second file for the same day replaces the first one, with the key `(supplier, business_date)`. *Contract:* a contact person and a statistic of late deliveries, which helps in the next negotiation.

**148. (Expert) After the introduction of a row filter, a nightly job writes 30% fewer rows into gold. There is no error. Explain.**

A row filter applies to *every* identity, including the service principal of the job. If it is not in the unrestricted group, it sees only part of the rows and writes this part as the truth. Nothing fails, because a filter does not raise an error. The solution: pipeline identities are named explicitly as an exception in the policy (`EXCEPT`), and this list is short and reviewed. The prevention: count the rows of important tables with the identity of the pipeline before and after each policy change, and check the volume in the job. The same applies to masks: a job that reads masked emails writes `***` into the target table, and a full load destroys the good values.

**149. (Hard) A For Each task shall call an API for 5,000 customers. What do you consider?**

One iteration per customer is the wrong unit. Each has overhead for the start, and there are limits for the number of iterations and concurrent tasks. Form groups, for example 50 portions of 100 customers, and give each iteration one portion. Set the concurrency according to the limit of the *API*, not of your cluster. Each portion stores its result and its status, so that a repair runs only the failed ones. Use retries with growing pauses, and respect the answer "429, wait 30 seconds". Alternatively, a single Spark task with `mapInPandas` and a controlled number of partitions does the same with less orchestration. I choose For Each when the portions need separate logs and repairs.

**150. (Expert) You take over a platform with 600 jobs, no documentation and an angry finance director. What do you do in the first 30 days?**

*Week 1, listen and measure:* ten conversations with consumers: which five numbers must be right? From system tables: cost per job, failures, owners, tables without readers. *Week 2, protect:* backups and rights for the critical tables, service principals instead of personal accounts, alerts on freshness for these five numbers. *Week 3, one visible success:* repair the report that annoys the finance director most, and explain the cause in one page. Switch off the ten most expensive jobs without readers, after two weeks of notice. *Week 4, plan:* a list of the risks with cost and proposal, three goals for the quarter, and what we will *not* do. No new architecture in the first month. Trust comes from the first promise that you keep.
## Eight worked system designs

Each design follows the method from Day 26: requirements, sizing, architecture, trade-offs, failures, cost, follow-up questions. Work on each one for 40 minutes on paper before you read the solution. All volumes and prices are assumptions for the exercise. Say this in the interview too, and calculate aloud.

### Design 1. Live stock for quick commerce

**Task.** "Customers order products that are not on the shelf any more. Build a system that shows the real availability in the app."

**Requirements that you clarify.**

- 400 stores with 8,000 products each. The app shows "available", "only a few" or "sold out", not the exact number.
- The information may be 10 seconds old. Overselling must be prevented at checkout, not in the catalogue.
- Planners need the history: when was which product sold out, and what revenue was lost?
- Out of scope: ordering new goods from suppliers.

**Sizing.** 400 × 8,000 = 3.2 million store-product pairs. About 2.5 million stock events a day (sales, deliveries, corrections) are 29 per second on average, and about 300 per second in the evening peak. With 300 bytes per event, that is 750 MB a day. The write side is *small*. The read side is large: 3,000 product pages per second. So the difficult parts are correctness and reading, not volume. Say this sentence early.

```text
 POS, app orders, goods receipt                       Lakebase (Postgres)
        |                                              availability per store
        v                                              and product  <---- app reads by key (+ cache, 5 s)
   Event Hubs  ---> bronze.stock_events                      ^
   key = store_id        |                                   | synced table or direct write
                         v                                   |
                 silver.stock_current  ----------------------+
                 (running sum per store, product)
                         |
                         +--> gold.stockout_periods ---> planners, forecast model
   Order service (OLTP) reserves the last item in its own transaction <--- the only place that prevents overselling
```

**Main decisions.**

1. *Events, not levels.* The source sends "minus 2, sale 4711", not "now 5". Changes can be added up, checked and corrected. Each one has an event ID, because a repeated "minus 2" would be wrong.
2. *The running level.* A stateful stream keeps the sum per store and product. In addition, a daily count in the store sets a new starting value. Without it, small errors add up for ever.
3. *Serving.* The app reads by key from Lakebase with a short cache. It must not query a SQL warehouse 3,000 times per second.
4. *The border.* The lakehouse informs. The order service decides. At checkout, it reserves the item in a database transaction. A lakehouse table is not suitable for locks between customers.

**Trade-offs.** A direct write from the stream to Lakebase is faster than a synced table, but you must build retries and idempotent updates yourself. Showing "only a few" instead of "3" hides the delay and reduces complaints.

**Failures.** *Stream stops:* the app shows old values. So each row has a time stamp, and above 2 minutes the app shows "availability not confirmed". *Event missing:* the daily count corrects it; the difference is a quality measure per store. *Order of events wrong:* sums do not depend on the order, but the count does, so it is applied as "value at time T plus later events".

**Cost.** One small stream around the clock, a small Lakebase instance, little storage. The expensive part would be a warehouse as the backend for the app. Compare the cost with the value: each prevented wrong order saves a refund and a customer.

**Follow-up questions.** *"Why not calculate directly in the order database?"* Possible, if it is one database and receives all events. As soon as POS, app and warehouse are separate systems, you need the event stream. *"What at 100 times the stores?"* 30,000 events per second and 320 million pairs: the state must be distributed over more partitions, and the serving database needs partitions or more instances. The architecture remains.

### Design 2. One customer view for an insurance group

**Task.** "Our five companies want to know that Ms Nair with car insurance and Ms Nair with health insurance are the same person."

**Requirements.** 120 million customer records in 5 systems, probably about 70 million people. 2 million changes a day. Marketing wants one view per person, service needs the contracts of the caller, and compliance demands consent for each purpose. A wrong combination is worse than a missed one, because it could show a stranger's health data. *This one sentence determines the design.*

**Sizing.** Comparing each record with each other would be 120M × 120M / 2, or about 7 × 10¹⁵ pairs: impossible. With blocks (same phone, same email, same birth date and similar name) with 20 records on average, it is 120M × 20 / 2 = 1.2 billion pairs. That is a normal Spark job.

```text
 5 systems --CDC--> bronze --> silver.customer_std         (names, phones and addresses in one format)
                                   |
                                   v
                          candidate pairs (blocking) --> score per pair --> 3 classes
                                                                             |-- sure:    connect automatically
                                                                             |-- unclear: a person decides (App)
                                                                             '-- no:      separate
                                                                 |
                                   silver.identity_links (record -> person_id, reason, score, valid_from)
                                                                 |
            gold.person_360  <-- connected components, rules for the "best" value of each field
              |        |        |
          marketing  service   analytics        each with its own view: filter by consent and company
```

**Main decisions.**

1. *Exact rules first, then scores.* A verified ID number or a confirmed phone number and a birth date are sufficient for a connection. A model or a similarity function handles the rest. Most of the value comes from cleaning and exact rules.
2. *Links as their own table.* The original records are never changed or combined. A wrong connection can be undone by closing one row. This is the most important property of the system.
3. *Stable person ID.* If two groups become one, the older ID survives, and the other one stays as an alias. Otherwise all consumers lose their references.
4. *Rules for each field.* Address: from the newest contract. Email: the confirmed one. Name: from the ID document.
5. *Consent as data.* A row per person, purpose and time. Views for marketing join it as a hard filter.

**Trade-offs.** High precision means that some duplicates remain. That is acceptable here. For a newsletter, the answer would be different. Buying a master data management product is a real alternative if stewards need a mature interface.

**Failures.** *A group grows to 10,000 records:* a bad identifier, such as the phone number of a broker. Limit the size of a group and keep a list of blocked values. *Wrong connection reported:* split it, inform the affected companies, and add the case to the test set. *Erasure request:* the links table shows all source records of the person. That is an advantage that you should mention.

**Cost.** The first complete run is large, the daily one processes only changed blocks. The largest cost is people who check the unclear class, so its size is a number to optimise.

**Follow-up questions.** *"How do you measure quality?"* Take 2,000 pairs labelled by two people, with precision and recall per class, repeated each quarter. *"Real time for the call centre?"* The search for the caller reads the finished view by phone number from Lakebase. The matching itself can stay hourly.

### Design 3. Sensor data from twelve factories

**Task.** "We want to see machine failures before they happen."

**Requirements.** 12 factories, 400 machines each, 50 sensors per machine, one value per second. Operators need an alarm within 5 seconds, engineers want to explore 30 days of raw data, and data scientists want two years for training. The connection of some factories fails for hours.

**Sizing.** 12 × 400 × 50 = 240,000 values per second, or 20.7 billion a day. At 60 bytes, that is 14 MB per second and 1.2 TB a day. Sending each value as a message would be 240,000 messages per second. If the gateway packs one message per machine and second, it is 4,800. *This change at the source saves more than any tuning later.*

```text
 machine -> gateway in the factory ------------------------------+--> alarm on site (rules, < 1 s, works offline)
             (packs 50 values, buffers 48 h)                     |
                                                                 v
                                                     Event Hubs / Zerobus, key = machine_id
                                                                 |
                              bronze.telemetry (30 days) <-------+
                                     |
                      stream: 10-second features per sensor (min, max, mean, slope)
                                     |                         \
              silver.features_10s (2 years)                     \--> rules and model score --> alarm for the operator
                                     |                                                      
              training, maintenance history, dashboards      gold.machine_health
```

**Main decisions.**

1. *Safety stays in the factory.* An alarm that protects people must not depend on the internet. The cloud is for predictions and comparison.
2. *Raw data for 30 days, features for two years.* 10-second features are 24,000 rows per second instead of 240,000, a tenth. Around each failure, keep the raw data for ever: it is the most valuable training data.
3. *Time from the machine, with a check.* Clocks are wrong. Compare with the arrival time and correct a constant offset. Limit time stamps in the future, otherwise the watermark jumps.
4. *Layout:* cluster by machine and time, because nearly every query asks for one machine and a period.

**Trade-offs.** One row per machine and second with 50 columns is compact, but machines have different sensors. One row per value is flexible, but 50 times longer. Compromise: a map or `VARIANT` in bronze and typed tables per machine type in silver.

**Failures.** *A factory is offline for 6 hours:* the gateway sends old data later, together with new data. A common watermark would drop the old part. So use a separate flow per factory, or calculate features on the gateway. *A sensor sends a constant value:* a rule for "no change for 10 minutes" is an alarm about the sensor, not about the machine. *Too many false alarms:* operators ignore the system. So measure the share of useful alarms from the first day.

**Cost.** Assumption: compression 5 to 1 gives 250 GB a day, 7.5 TB for 30 days. Compute for a continuous stream dominates, so ask whether the cloud part really needs 5 seconds, or whether 1 minute is enough because the fast alarm is on site.

**Follow-up questions.** *"How do you get training labels?"* From the maintenance system: failure, time and part. Their quality decides the success, so start there. *"Why not a time series database?"* Good for the local dashboard. For joins with orders, maintenance and materials, the lakehouse is better. Both can exist.

### Design 4. Regulatory reporting for a bank

**Task.** "The regulator wants 40 daily and monthly reports. For each number, we must show where it comes from, even eight years later."

**Requirements.** 60 source systems, 30 million accounts. Reports must be ready at 06:00. Each number must be reproducible: "calculate the report of 31 March 2024 again, exactly as it was then" *and* "with the corrections that arrived later". Four eyes for each release. Traceable to the source record.

**Sizing.** 30 million positions per day × 400 bytes = 12 GB a day, about 44 TB for ten years before compression. The amount is moderate. The difficulty is proof, not speed.

```text
 60 sources --> bronze (unchanged, with file ID, hash, arrival time)   retention 10 years, no deletion
                   |
                   v
      silver: positions, customers, rates       BITEMPORAL: valid_from/to  +  known_from/to
                   |   \
                   |    reconciliation with the general ledger (limit per account group) --> open differences (App)
                   v
      gold.report_lines (report, period, version, line, amount, rule_version, run_id)
                   |
             release by two people --> locked version --> file for the regulator (hash stored)
```

**Main decisions.**

1. *Two time axes.* Business time ("valid on 31 March") and knowledge time ("known on 5 April"). The original report filters `known_from <= report time < known_to`. The corrected one uses today. No other requirement influences the model so much.
2. *Version of the code.* Each line has the Git commit of the rule. Reproduction means data of that time *and* code of that time.
3. *Do not use time travel for this.* Table history is a tool for days or weeks, not an archive for eight years. The bitemporal columns are the archive.
4. *Reconcile before you report.* The sum of the positions must match the general ledger. A difference above the limit stops the release, not the calculation.
5. *Separation of duties.* Developers cannot change production data. Manual corrections are records with a reason and approval, as an input of the pipeline.

**Trade-offs.** A classic batch pipeline with a clear daily cut is better here than streaming. Everything that is late goes into the next version of the report. Do not offer real time only because it is modern.

**Failures.** *A source is missing at 04:00:* a rule agreed before: use yesterday's position with a mark, or delay the report. The business decides, not the engineer on duty. *Rule was wrong for three months:* calculate again as a new version, compare line by line and explain the difference. *Employee questions a number:* from the line through `run_id` to the source file and its row.

**Cost.** Storage is cheap compared with a fine. Use normal serverless jobs at night, and separate compute for recalculations at the end of the month.

**Follow-up questions.** *"How do you show lineage at row level?"* Unity Catalog shows tables and columns. For rows, carry the source keys and the file ID through all layers. *"How do you test a new rule?"* Run both versions in parallel for two periods, and give a report of differences to the department.

### Design 5. Security log platform

**Task.** "The security team pays too much for its log system and can only search 30 days. Build an alternative."

**Requirements.** 20 TB a day from firewalls, servers, cloud audit logs and end devices. Detection rules within 1 to 5 minutes. Interactive search over 90 days, investigation over one year. 200 rules, 40 analysts.

**Sizing.** 20 TB a day is 231 MB per second on average and about 700 in peaks. At 500 bytes per event, that is 40 billion events a day. Assumed compression 8 to 1: 2.5 TB a day, 225 TB for 90 days, about 900 TB for a year. So the main task is layout: a search for one IP address must not read 225 TB.

```text
 sources --> collectors --> Event Hubs / files in ADLS --> bronze.<source>  (VARIANT + time + source)
                                                              |
                                      normalise to a common schema (time, actor, action, target, ip, result)
                                                              |
                                        silver.events  (clustered by event_date and ip or user)
                                          |            |                \
                           streaming rules (minutes)   |                 '-> gold: summary per user, host, hour
                                          |            scheduled rules (hourly, need history)
                                          v
                                   alerts --> ticket system          analysts: SQL warehouse, notebooks, Genie
```

**Main decisions.**

1. *A common schema.* A rule such as "login from two countries in one hour" must work for all sources. Fields that do not fit remain in a `VARIANT` column.
2. *Two kinds of rules.* Simple rules on single events run in a stream. Rules with history run hourly as SQL. Running all 200 rules as separate streams would read the data 200 times. So one stream evaluates many simple rules in one pass.
3. *Search by value.* Cluster by date and the most frequent search field. Build small additional tables: "IP address → days and sources in which it appears". An analyst asks these first and reads only the relevant days.
4. *Tiers.* 90 days in silver, then a compact table with fewer columns. Store the raw data cheaply with an agreed time for reading.
5. *Separate protection.* The platform team must not be able to delete security logs, because insiders are also part of the threat. So use an own storage account with immutability rules and an own catalog.

**Trade-offs.** A specialised product offers ready-made rules, cases and connectors. The lakehouse offers low storage cost and free analysis. Realistic: send the 10% of the logs that need immediate detection to the special product, and everything to the lakehouse. Promise a saving only after this comparison.

**Failures.** *A source sends nothing:* this is itself an alarm, because attackers switch off logs. *Storm of events after an attack:* limit per source, so that one source does not slow the others. *Format changed:* rows with an unknown format go to quarantine; the share is monitored.

**Cost.** With an assumed price of 0.02 per GB and month, 225 TB cost about 4,500 a month. The stream and normalisation cost more than the storage. The largest saving is to drop useless events at the collector: often 30% of the volume are debug messages that no rule reads.

**Follow-up questions.** *"An analyst searches for text without a field."* Offer a search over the summary tables first, then a limited period. A full text search over 225 TB is a promise that you should not make. *"Who may read the logs?"* They contain personal data and sometimes passwords. Mask known patterns while normalising, and log each access.

### Design 6. Features for video recommendations

**Task.** "The homepage of our video app should react to what the user has just watched."

**Requirements.** 50 million users, 10 million active per day, 200,000 videos. The homepage must be ready in 150 ms, of which 50 ms are for features. The last views should have an effect within a minute. Data scientists test new models each week.

**Sizing.** 10 million × 200 events = 2 billion events a day, 23,000 per second on average, about 115,000 in the peak. At 1 KB, 2 TB a day. Homepage: 10 openings per user are 100 million a day, 1,200 per second on average and 6,000 in the peak. Online store: 50 million × 2 KB = 100 GB.

```text
 app events --> Event Hubs --> bronze --> silver.views --+--> batch features, daily     (taste over 90 days)
                                   \                     '--> training set, point in time ---> training (MLflow)
                                    '--> stream, 1 min ------> fresh features (last 20 videos)        |
                                                |                                                     v
 homepage --> recommendation service --> online store (Lakebase) --> candidates (vector search, 500)  model in UC
                     ^                                                      |                          |
                     '------------------------ ranking of 500 videos <------'--- model serving <-------'
                                                      |
                                       log: shown, position, model version, features  --> bronze (for training)
```

**Main decisions.**

1. *Two steps.* First select 500 of 200,000 videos quickly (similar vectors), then sort these with a better model. Scoring all 200,000 per request is not possible in 150 ms.
2. *Two speeds for features.* Taste changes slowly: daily batch. The current session changes fast: stream. Only the second needs expensive infrastructure.
3. *One definition.* Features are defined once and used for training and serving. Training sets join with the time of the event, so that the model does not learn from the future.
4. *Log what was shown.* Including the position and the features used. Without this log, you can learn only from clicks, and you do not know what the user ignored. It is the part that candidates forget most often.
5. *Always have a fallback.* If the features do not arrive in 50 ms, show popular videos in the user's language.

**Trade-offs.** Calculating recommendations for all users each night is much simpler and gives perhaps 80% of the benefit. I would build this version first and use it as the comparison for the expensive one. A good interviewer waits for this sentence.

**Failures.** *Stream is late:* the page uses the daily features; quality falls, but nothing breaks. *New model worse:* traffic share of 5% first, automatic stop at a falling view time. *Feedback loop:* popular videos become more popular. Keep a small share of random suggestions and measure diversity.

**Cost.** Serving and the online store run around the clock. Limit the features online to those that the model really uses. Cost per 1,000 homepages is the number for the discussion.

**Follow-up questions.** *"New user without history?"* Popular videos by region and language, a few questions at the start, and quick learning from the first three views. *"How do you know that it works?"* An A/B test on viewing time and on users who return after 7 days, not on clicks alone.

### Design 7. A data platform for fourteen companies

**Task.** "Our group has 14 companies, and each builds its own data platform. Create a common one without blocking anyone."

**Requirements.** 250 data people, 40 workspaces, 3,000 tables, three countries. The companies are legally separate. The group needs 25 common key figures. The central team has 8 people. *So the central team can build a platform, but not the pipelines.*

**Sizing.** Here you count people and objects, not bytes. If each new data product needs a day of central work, 8 people are the bottleneck at 30 requests per week. So the target is "zero tickets for the normal case".

```text
                         GROUP CATALOG: 25 key figures, metric views, shared dimensions
                                        ^ reads only published products
      +---------------------+-----------+----------+----------------------+
      | company A           | company B            | company N            |   each: own catalogs (dev, prod),
      | bronze silver gold  | ...                  | ...                  |   own workspaces, own budget, own service principals
      +----------^----------+-----------^----------+----------^-----------+
                 |                      |                     |
   PLATFORM (8 people): template for a new product | network | identities | policies by tag | cost report | CI/CD
```

**Main decisions.**

1. *Each company owns its data* and its quality. The platform team owns the way in which it is built.
2. *A template instead of a manual.* A command creates the repository, the bundle, the pipeline, tests, tags and the alert. A team has its first product in production in a day.
3. *A product is a contract:* owner, description, schema, freshness promise, quality rules, contact. Only tables with a contract may be published to the group.
4. *Rules by tag.* Personal data gets a tag, and policies at catalog level apply automatically. Teams cannot remove them.
5. *Isolation:* one metastore per region, a catalog per company bound to its workspaces, separate storage accounts. Exchange inside a region with grants, between regions and countries with OpenSharing.
6. *Show cost.* Each company sees its spending every week. This changes behaviour more than limits.

**Trade-offs.** Full freedom gives 14 definitions of "customer". Full standardisation gives a queue at the central team. My border: common are identity, network, security, naming and 25 definitions. Everything else is up to the companies.

**Failures.** *A company publishes bad data:* its contract is marked as broken, consumers are informed automatically, and the last good version remains. *A company leaves the group:* its catalogs, storage and workspaces are separate, so it can be cut out. Mention this case; it is realistic and often decides the design. *Nobody uses the template:* then it is worse than the old way. Ask why, and do not force it.

**Cost.** Common commitment for a better price, separate budgets. The platform team pays only for the shared parts.

**Follow-up questions.** *"Is this data mesh?"* Yes, in the useful part: ownership in the domains, products, self-service and automatic governance. I avoid the word in front of the management and talk about responsibility. *"How do you start?"* With two companies that want to do it, and one key figure of the group. Not with 14 at the same time.

### Design 8. Dynamic delivery fees

**Task.** "If there are many orders and few riders, the delivery fee should rise. If it is quiet, it should fall."

**Requirements.** 2,000 zones, a new fee every minute. The app shows the fee with each opening: 5,000 requests per second in the peak. A customer must pay the fee that they saw. Legal limits: a maximum factor and no use of personal characteristics. The company must be able to explain each fee later.

**Sizing.** 2,000 zones × 1,440 minutes = 2.88 million decisions a day: small. Input: orders and rider positions, some thousands per second. Reading: 5,000 per second. So the calculation is easy. Stability, fairness and proof are difficult.

```text
 orders, rider positions --> Event Hubs --> stream: demand and free riders per zone, 1 min
                                                      |
                     forecast per zone (15 min, daily training) --> decision: rules + limits + smoothing
                                                      |                              |
                                   table fee_decisions (inputs, rule version, fee)   v
                                                      |                       Lakebase / cache --> app
                                             control group, reports                  |
                                                                   order service: fee_id, valid for 5 minutes
```

**Main decisions.**

1. *A fee is an object.* It has an ID, a zone, a value and an end of validity. The app shows it, and the order contains the `fee_id`. So the customer pays what they saw, although the price has changed in the meantime.
2. *Rules around the model.* The model suggests, rules decide: a maximum factor, a maximum change per minute, no increase in case of a disaster. The rules are simple, readable and versioned.
3. *Smoothing.* If the fee reacts too quickly, demand falls, the fee falls, demand rises again: the system swings. Average over several minutes, and use different limits for rising and falling.
4. *Store every decision with its inputs.* "Why did I pay 60 rupees at 19:42?" must have an answer after a year.
5. *Control group.* Some zones or hours always have the normal fee. Otherwise nobody can say whether the system earns money or only annoys customers.

**Trade-offs.** One minute in a normal micro-batch is enough. Real-time mode would be more expensive and gives no benefit, because smoothing takes minutes anyway. Zones that are too small have too little data; combine them at night.

**Failures.** *No new data for 3 minutes:* return to the normal fee, never freeze a high one. *Positions of riders are missing:* it looks like "no riders", and the fee would explode. So check the *number of sending devices* before the calculation. *Wrong rule released:* a switch that sets all zones to normal within a minute, usable by operations without a developer.

**Cost.** One continuous small stream and a small serving database. The benefit is measured by the control group: additional completed deliveries minus lost customers.

**Follow-up questions.** *"How do you check fairness?"* Compare average fees between districts with a similar distance. If poor districts pay more because fewer riders are there, this is a decision for the management, and you must show it to them. *"Personal prices?"* Technically easy. I would advise against it because of law and trust, and would want a written decision.

## Twelve behavioural questions

For each question: what is really asked, how to structure the answer, and what to avoid. Use your own experiences. The examples are patterns, not texts to learn by heart. Day 28 explains the story format.

**1. "Tell me about a time when you disagreed with your manager."**
*Really asked:* can you contradict without damage, and then support the decision? *Structure:* the decision, your concern with one number, how you presented it (in private, with an alternative), the result, and how you behaved afterwards. *Good sign:* you name what your manager was right about. *Avoid:* a story in which the manager was stupid and you were right in the end.

**2. "Describe a project that failed."**
*Really asked:* do you take responsibility, and do you learn? *Structure:* the goal, your part in the failure, the first sign that you ignored, the consequence, and what you do differently since then, with an example of a later project. *Avoid:* a hidden success ("we were two days late"), and "the customer did not know what they wanted".

**3. "How do you convince a team that does not want to change?"**
*Really asked:* influence without power. *Structure:* you first asked why they object, found a real reason among the objections, started with a small test that hurt nobody, and let a member of the team present the result. *Good sign:* you changed your plan because of an objection. *Avoid:* "then the boss decided it".

**4. "Tell me about the most difficult technical problem that you have solved."**
*Really asked:* method, not heroism. *Structure:* the symptom, two hypotheses that were wrong, the observation that led to the cause, the repair, and the protection against repetition. Explain it so that a person without your background can follow, and wait for questions about details. *Avoid:* ten minutes of architecture before the problem appears.

**5. "You have three urgent requests and time for one. What do you do?"**
*Really asked:* do you decide by value or by volume of the voice? *Structure:* ask what happens if it is done a week later, compare damage and effort, propose an order, let the *requesters* decide in case of conflict, and tell the losers a date. Use a real example. *Avoid:* "I work at the weekend."

**6. "Tell me about a colleague whose performance was weak."**
*Really asked:* honesty and care. *Structure:* a concrete observation, not a judgement about character; a private conversation; the cause (unclear task, private burden, missing knowledge); an agreement with a date; the outcome, also if it was not good. *Avoid:* names, gossip, or doing the work for the person in silence.

**7. "How do you explain a data problem to someone without a technical background?"**
*Really asked:* can we send you to the management? *Structure:* first the consequence ("the revenue on slide 4 is 3% too high"), then what you do and until when, then the cause in one picture from everyday life. Give an example with the exact words that you used. *Avoid:* explaining shuffle to the finance director.

**8. "When did you last learn something completely new?"**
*Really asked:* speed and honesty about gaps. This is your chance to present this 30-day path: what you planned, how you measured progress, what was harder than expected, and what you still cannot do. *Good sign:* you name a gap without being asked. *Avoid:* calling yourself an expert after 30 days. "I can explain and build it, and I have not yet operated it at large scale" is a strong sentence.

**9. "Tell me about a decision that you made with incomplete information."**
*Really asked:* courage and risk awareness. *Structure:* what you knew, what was missing, what waiting would have cost, whether the decision could be reversed, which sign would have changed your mind, and the result. *Good sign:* you distinguish between decisions that can be undone and those that cannot. *Avoid:* "I had a good feeling."

**10. "What would your last team say about you?"**
*Really asked:* self-knowledge; the reference call may follow. *Structure:* one strength with a scene as proof, one weakness that is real but not disqualifying, and what you do about it. For example: "I explained too much in reviews. Now I write one sentence and offer a call." *Avoid:* "I am a perfectionist."

**11. "Why do you want to move from software development to data engineering?"**
*Really asked:* is it a plan or an escape? *Structure:* a moment in which data was the more interesting part of your work, what you bring with you (tests, versioning, operation of services), what you have built since then, and why this company. *Avoid:* the salary as the first reason, and speaking badly about your present work. State honestly how many years of data work you have. The interviewer sees it in your resume anyway.

**12. "What questions do you have for us?"**
*Really asked:* do you think like a person who will take responsibility? Prepare five and ask three: "Which number do people here not trust?" "What did the last serious data incident look like, and what changed afterwards?" "What should be different after my first six months?" "Who decides if a team wants a different tool?" "How much does the platform cost, and who looks at it?" *Avoid:* asking only about holidays and working from home in the technical round. Those questions belong in the conversation with HR.
