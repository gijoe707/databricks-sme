# Part 6: Cheat sheets, glossary and final revision

Eleven sheets, a glossary, the table of old and new names, and the sheet for the last 24 hours. The sheets do not explain; the lessons do. If a line on a sheet means nothing to you, go back to the lesson named in the title.

## Sheet 1. Spark tuning (Days 3, 4, 6)

**Order of diagnosis:** waiting or running? → slowest stage → longest task compared with the median → spill, shuffle, garbage collection → plan.

| What you see | Likely cause | First action |
|---|---|---|
| Max task many times longer than the median | Skew | Filter null or junk keys, broadcast, let AQE split, then salt |
| All tasks slow, much spill | Partitions too large | More shuffle partitions, more memory per core |
| Thousands of tasks under 100 ms | Partitions too small | Let AQE combine them, larger files |
| Executors idle, driver busy | Planning, listing, `collect`, loop of `withColumn` | Fewer files, one `select`, no driver work |
| Many files read, few rows returned | No pruning | Clustering, plain column in the filter, statistics |
| `BatchEvalPython` or `ArrowEvalPython` in the plan | Python UDF | Built-in function, else pandas UDF |
| Join output much larger than input | Wrong or missing key | Check uniqueness of the key first |
| Executor lost, exit code 137 | Memory outside or inside the heap | Smaller partitions, check `explode`, `collect_list`, pandas |

| Join | Shuffle | Good for | Fails with |
|---|---|---|---|
| Broadcast hash | None on the large side | One small side | Driver or executor memory, 8 GB limit |
| Shuffled hash | Both sides | Medium side fits per partition | Memory per partition |
| Sort-merge | Both sides, sort | Two large sides | Skew, spill |
| Nested loop | Broadcast or all pairs | Conditions without equality | Time |

| Setting | Default | Meaning |
|---|---|---|
| `spark.sql.shuffle.partitions` | 200 (`auto` possible on Databricks) | Partitions after a shuffle |
| `spark.sql.files.maxPartitionBytes` | 128 MB | Target size when reading |
| `spark.sql.autoBroadcastJoinThreshold` | 10 MB (AQE limit on Databricks 30 MB) | Limit for automatic broadcast |
| `spark.sql.adaptive.enabled` | true | AQE |
| `spark.sql.broadcastTimeout` | 300 s | Time to build the small side |

**Rules of thumb:** 100 to 200 MB per shuffle partition; tasks × cores: 2 to 3 tasks per core; test one change at a time and compare bytes read, not only time.

## Sheet 2. Delta Lake commands (Days 5, 6)

*SQL · Not executed here*

```sql
-- Create and lay out
CREATE TABLE t (id BIGINT, ts TIMESTAMP, amount DECIMAL(10,2)) CLUSTER BY (ts);
ALTER TABLE t CLUSTER BY (id);            -- new keys; OPTIMIZE FULL reorganises old data
ALTER TABLE t CLUSTER BY AUTO;            -- managed tables: Databricks chooses

-- Change
MERGE INTO t USING s ON t.id = s.id AND t.ts >= '2026-11-01'
WHEN MATCHED AND s.seq > t.seq THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.ts >= '2026-11-01' THEN DELETE;
INSERT INTO t REPLACE WHERE ts >= '2026-11-01' AND ts < '2026-11-02' SELECT * FROM s;
INSERT INTO t REPLACE USING (id) SELECT * FROM s;

-- Look
DESCRIBE DETAIL t;                        -- size, number of files, features
DESCRIBE HISTORY t;                       -- who, what, metrics
SELECT * FROM t VERSION AS OF 12;         -- or TIMESTAMP AS OF '2026-11-01'
SELECT * FROM table_changes('t', 12, 15); -- change data feed

-- Repair and maintain
RESTORE TABLE t TO VERSION AS OF 12;
UNDROP TABLE t;
OPTIMIZE t;
REORG TABLE t APPLY (PURGE);              -- physically removes deleted rows from current files
VACUUM t;                                 -- removes old files, default older than 7 days
CREATE TABLE b DEEP CLONE t;   CREATE TABLE x SHALLOW CLONE t;
```

| Property | Meaning |
|---|---|
| `delta.deletedFileRetentionDuration` | How long old data files stay (default 7 days) |
| `delta.logRetentionDuration` | How long the history stays (default 30 days) |
| `delta.enableChangeDataFeed` | Older change data feed |
| `delta.enableRowTracking` | Stable row IDs |
| `delta.enableDeletionVectors` | Mark rows instead of rewriting files |
| `delta.dataSkippingStatsColumns` | Columns with statistics |
| `delta.appendOnly` | No updates or deletes |

**Two writers:** append + append never conflict. Two changes of the same row always do. The rest depends on deletion vectors and row-level concurrency.

## Sheet 3. Structured Streaming (Days 9, 10)

```text
watermark = highest event time seen - allowed delay        (used from the NEXT batch on; never moves back)
window closes when  watermark >= window end
exactly once = source that can be read again + checkpoint + idempotent sink
```

| Trigger | Use |
|---|---|
| `processingTime="1 minute"` | Continuous |
| `availableNow=True` | Scheduled: process everything, then stop |
| Real-time mode | Latency below a second |

| Output mode | Writes | Needs |
|---|---|---|
| Append | Final rows only | Watermark for aggregations |
| Update | Changed rows | Sink with `MERGE`, for example `foreachBatch` |
| Complete | Everything each time | Small result |

*Python · Not executed here*

```python
def upsert(batch, batch_id):
    batch.createOrReplaceTempView("s")
    batch.sparkSession.sql("MERGE INTO gold.t t USING s ON t.k = s.k WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")

(df.withWatermark("event_ts", "10 minutes")
   .groupBy(F.window("event_ts", "5 minutes"), "store_id").agg(F.sum("amount").alias("amount"))
   .writeStream.outputMode("update").foreachBatch(upsert)
   .option("checkpointLocation", path).trigger(availableNow=True).start())
```

| Need | Tool |
|---|---|
| Remove duplicates in a stream | `dropDuplicatesWithinWatermark` |
| Join two streams | Watermark on both sides and a time condition |
| Own state, timers | `transformWithState` |
| Limit the first batch | `maxFilesPerTrigger`, `maxBytesPerTrigger`, `maxOffsetsPerTrigger` |
| Ignore updates in a Delta source | `skipChangeCommits` |

**New checkpoint needed:** other grouping key, window, aggregation, source or target. **Never** share a checkpoint between two queries.

## Sheet 4. Ingestion and Lakeflow pipelines (Days 8, 11, 12)

| Situation | Tool |
|---|---|
| Files in cloud storage | Auto Loader (`cloudFiles`, `read_files`) |
| Database or SaaS with a connector | Lakeflow Connect |
| Message bus | Kafka source (also for Event Hubs) |
| Application pushes rows directly | Zerobus |
| Small, rare, manual load | `COPY INTO` or upload |
| Read without a copy | Lakehouse Federation |

| Auto Loader option | Meaning |
|---|---|
| `schemaLocation` | Where the schema is remembered |
| `schemaEvolutionMode` | `addNewColumns` (default without a schema), `rescue`, `failOnNewColumns`, `none` |
| `schemaHints` | Fix single types |
| `rescuedDataColumn` | Keeps what does not fit |
| `cleanSource` | Move or delete processed files |

| | Streaming table | Materialized view |
|---|---|---|
| Each input row | Once | As often as needed |
| Source is updated | Not reflected | Reflected |
| Logic changes | Only for new rows | For all rows |
| Use for | Bronze, large appends, CDC targets | Joins, aggregates, gold |

*SQL · Not executed here*

```sql
CREATE OR REFRESH STREAMING TABLE silver.customers_scd2;
CREATE FLOW f AS AUTO CDC INTO silver.customers_scd2 FROM STREAM(bronze.customer_changes)
KEYS (customer_id) APPLY AS DELETE WHEN op = 'DELETE' SEQUENCE BY change_ts
COLUMNS * EXCEPT (op) STORED AS SCD TYPE 2;
```

**Expectations:** warn (`EXPECT`), drop (`ON VIOLATION DROP ROW`), fail (`ON VIOLATION FAIL UPDATE`). A null result counts as failed only if you handle it: use `coalesce(rule, false)` when you split into good and quarantine.

**Protect bronze:** `pipelines.reset.allowed = false`.

## Sheet 5. Lakeflow Jobs and modelling (Day 13)

| Element | Remember |
|---|---|
| Triggers | Schedule, file arrival, table update, continuous, manual, API |
| Task types | Notebook, Python wheel or script, SQL, pipeline, dbt, JAR, run job, If/else, For each, dashboards |
| Run-if | All succeeded (default), at least one succeeded, none failed, all done, at least one failed, all failed |
| Values between tasks | `dbutils.jobs.taskValues` for small values, tables for data |
| Repair run | Only failed and dependent tasks, with the same or changed parameters |
| `max_concurrent_runs` | 1 is the safe choice |

| Write pattern that can be repeated | When |
|---|---|
| `REPLACE WHERE` for a period | Daily batch |
| `MERGE` by key and sequence | Changes |
| Checkpoint and append | Streams |
| `txnAppId`, `txnVersion` | `foreachBatch` to several targets |

**Modelling:** name the grain first. Additive: revenue. Semi-additive: stock (not over time). Non-additive: rates (store numerator and denominator). SCD 1 overwrites, 2 keeps rows, 3 keeps a column. Primary and foreign keys are information only; `NOT NULL` and `CHECK` are enforced.

## Sheet 6. Unity Catalog privileges (Days 15, 16)

```text
metastore (one per region) > catalog > schema > table | view | materialized view | volume | function | model
```

| Task | Privileges |
|---|---|
| Read a table | `USE CATALOG`, `USE SCHEMA`, `SELECT` |
| Write rows | the above and `MODIFY` |
| Create a table | `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE` |
| Read or write files in a volume | `USE ...` and `READ VOLUME` or `WRITE VOLUME` |
| Run a function or use a model | `USE ...` and `EXECUTE` |
| See without reading | `BROWSE` |
| Manage rights without being the owner | `MANAGE` |
| Create an external table | `CREATE EXTERNAL TABLE` on the external location, and `CREATE TABLE` |
| External engine | `EXTERNAL USE SCHEMA`, external access on the metastore |

- Rights are inherited downwards, also for future objects. There is no `DENY` for tables.
- `ALL PRIVILEGES` does not include `MANAGE`, `EXTERNAL USE LOCATION`, `EXTERNAL USE SCHEMA`.
- Column tags are **not** inherited from the table.
- A view reads with the rights of its owner. `session_user()` and `is_account_group_member()` look at the user.

| Protection | Scope |
|---|---|
| Row filter, column mask | One table, set by its owner |
| ABAC policy | Catalog or schema, follows governed tags, owner of a table cannot remove it |
| Dynamic view | Special logic, or older compute |

**Erasure:** `DELETE` → `REORG ... APPLY (PURGE)` → `VACUUM` after the retention → check volumes, clones, exports, features, indexes.

## Sheet 7. Azure security and networking (Day 17)

| Path | Protection |
|---|---|
| User → workspace | Front-end Private Link, IP access lists, Entra conditional access |
| Classic compute → control plane | No public IP (secure cluster connectivity), back-end Private Link |
| Classic compute → your data | VNet injection, private endpoints, NAT gateway, firewall |
| Serverless → your data | NCC with private endpoints, or a network security perimeter with the service tag; egress policies |

| Fact | Value |
|---|---|
| Subnets for VNet injection | 2 (host, container), each at least `/26` |
| Reserved addresses per subnet | 5 |
| Usable nodes | Addresses of one subnet minus 5 |
| Browser login with Private Link | One `browser_authentication` endpoint per region and private DNS zone |

**Identity order:** managed identity → OIDC federation → service principal with OAuth → token (avoid).

**Storage chain:** access connector (managed identity) → role *Storage Blob Data Contributor* → storage credential → external location → grants.

**403 or timeout?** 403 = the network works, the right is missing. Timeout = network or DNS.

## Sheet 8. CLI and bundles (Day 23)

*Command line · Not executed here*

```bash
databricks auth login --host https://<workspace>        # OAuth in the browser
databricks bundle init                                  # new project from a template
databricks bundle validate -t dev
databricks bundle plan     -t prod                      # shows changes, applies nothing
databricks bundle deploy   -t prod
databricks bundle run my_job -t dev --params run_date=2026-11-01
databricks bundle destroy  -t dev
databricks jobs list-runs --job-id 123 --limit 5
databricks jobs repair-run <run-id> --rerun-all-failed-tasks
databricks fs cp ./data dbfs:/Volumes/dev/bronze/landing --recursive
```

| In YAML | Resolved |
|---|---|
| `${var.catalog}`, `${bundle.target}`, `${resources.jobs.x.id}` | At deployment |
| `{{job.parameters.x}}`, `{{job.start_time.iso_date}}`, `{{tasks.a.values.b}}` | At run time |

| | `mode: development` | `mode: production` |
|---|---|---|
| Names | Prefix with user | As written |
| Schedules | Paused | Active |
| Pipelines | Development mode | Production |
| Identity | Developer | `run_as` a service principal |

**Order of a release:** format and unit tests → validate → deploy to test → run on small data → approval → deploy to production → check freshness and volume.

## Sheet 9. SQL patterns (Part 4)

| Task | Pattern |
|---|---|
| Newest row per key | `QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, id DESC) = 1` |
| Top n with ties | `QUALIFY RANK() OVER (...) <= n` |
| Running total | `SUM(x) OVER (PARTITION BY k ORDER BY d ROWS UNBOUNDED PRECEDING)` |
| Last 7 *days* | `RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW` |
| Consecutive days | `d - ROW_NUMBER() OVER (ORDER BY d)` is constant in a streak |
| Sessions | `SUM(IF(gap > limit, 1, 0)) OVER (ORDER BY ts)` |
| Rows without a partner | `LEFT ANTI JOIN` or `NOT EXISTS`, never `NOT IN` with nulls |
| Compare with null | `a <=> b` |
| Share of the total | `x / SUM(x) OVER ()` |
| Rows to columns | `SUM(IF(status = 'A', 1, 0))` or `PIVOT` |
| Fill missing days | `explode(sequence(d1, d2, INTERVAL 1 DAY))` and `LEFT JOIN` |
| Valid at a time | `ts >= valid_from AND (valid_to IS NULL OR ts < valid_to)` |
| Safe division | `try_divide(a, b)` or `a / NULLIF(b, 0)` |
| Overlap of two periods | `a.start < b.end AND b.start < a.end` |

**Logical order:** `FROM` → `WHERE` → `GROUP BY` → `HAVING` → window functions → `QUALIFY` → `DISTINCT` → `ORDER BY` → `LIMIT`.

**The default window frame** with `ORDER BY` is `RANGE UNBOUNDED PRECEDING TO CURRENT ROW`: rows with the same value are added together. Write `ROWS` if you mean rows.

## Sheet 10. Python and OOP (Part 5)

| Task | Tool |
|---|---|
| Count | `collections.Counter` |
| Group | `defaultdict(list)` |
| Queue, window | `deque(maxlen=n)` |
| k largest | `heapq.nlargest(k, it, key=...)` |
| Search in sorted data | `bisect` |
| Large file | Generator with `yield` |
| Resource | `with`, `@contextmanager` |
| Add behaviour | Decorator with `functools.wraps` |
| Money | `Decimal` or whole paise |
| Order of dependencies | `graphlib.TopologicalSorter` |

| Trap | Correct |
|---|---|
| `def f(x=[])` | `x=None`, create inside |
| `lambda: i` in a loop | `lambda i=i: i` |
| `if value:` for 0 or `""` | `if value is not None:` |
| `except:` | The exact exception |
| `is` for values | `==` |

| Principle | In one sentence |
|---|---|
| Single responsibility | One reason to change |
| Open/closed | New case = new class, not a new `if` |
| Liskov | A subclass keeps the promises of its base class |
| Interface segregation | Small protocols |
| Dependency inversion | Pass the client in, do not create it inside |

| Pattern | Use in data work |
|---|---|
| Strategy | Exchangeable rule or write mode |
| Factory, registry | Reader by file type |
| Template method | Fixed process, variable step |
| Decorator | Retry, logging, timing |
| Adapter | Foreign interface to your own |
| Repository | Hide storage in tests |

**Complexity:** dict and set O(1); sort O(n log n); `x in list` O(n); heap push O(log n); `list.pop(0)` O(n).

## Sheet 11. System design (Days 26, 27)

**Six steps in 45 minutes:** requirements (5) → sizing (5) → overview (5) → details of the hardest part (15) → failures and operation (10) → cost and alternatives (5).

**Questions first:** Who decides what with it? How fresh? How much, with peaks? How correct, may numbers change? How sensitive? What exists?

| Calculate | Formula |
|---|---|
| Events per second | Per day / 86,400 (≈ 1 million a day = 12 per second) |
| Peak | 3 to 10 × average, state your assumption |
| Volume per day | Events × bytes |
| Storage | Volume × days / compression (assume 5 to 10 for JSON to Parquet) |
| Cores | Volume / (time allowed × MB per second and core), then test |

| Question | Default answer | Change if |
|---|---|---|
| Batch or stream? | `availableNow`, hourly | Someone acts within minutes |
| Aggregates? | Materialized view | Only appends and very large |
| CDC? | `AUTO CDC` | Not on a pipeline |
| Serving to an app? | Lakebase | Analytical questions: SQL warehouse |
| Isolation of clients? | Catalog per large client, row filter for small ones | Law demands separate accounts |

**Always say something about:** idempotency, late data, backfill, schema changes, monitoring of freshness, rights, cost, and what you would leave out in version 1.

## Sheet 12. Incidents, tuning, migration, decisions (Part 7)

| Evidence | First suspicion | Case |
|---|---|---|
| Many teams fail in the same minute | Shared identity, network or policy | A5 |
| Input rate hundreds of times above normal | Replay after a lost checkpoint | A2 |
| Green jobs, one column slowly becomes null | Renamed field, look in `_rescued_data` | A3 |
| Total right, breakdown too high | Join returns more than one match | A6 |
| Wrong for some minutes, then right | Several tables published one after another | A8 |
| More workers have no effect | One hot partition, or a loop on the driver | A9, B3 |
| Largest key is null | Rows shuffled without a possible match | B1 |
| Short execution, long queue | Too many queries, not too small a warehouse | B7 |
| Fixed batch time for any number of rows | Cost per batch: state partitions, `OPTIMIZE` | B8 |

| When code moves | It changes silently |
|---|---|
| T-SQL `int / int` | Use `DIV` |
| T-SQL `DATEDIFF(day, a, b)` | Counts midnights. Use `datediff(b, a)`, not `datediff(DAY, a, b)` |
| T-SQL string comparison | Often ignores case and trailing spaces |
| Oracle empty string | Is `NULL` |
| Hive `CAST` of bad text | Is `NULL` in Hive, an error in Spark 4 |
| Pattern `YYYY` | Week-based year. Use `yyyy` |
| Informatica Router | Overlapping conditions send a row to several groups |
| Informatica variable port | Previous row. Use `lag` with partition and order |

- **History and changes:** start capture first, copy second, let the higher sequence number win.
- **Offsets and checkpoints** belong to one broker. Overlap by time, deduplicate by event ID.
- **Little's law:** running queries = arrivals per second × seconds per query.
- **Decision sentence:** "Given [requirement] I choose [option]. The price is [disadvantage]. I would change it if [condition]."

## Glossary

The terms are in groups, because you remember a term better beside its neighbours. "Confused with" names the mistake that interviewers hear most often.

### Platform and compute

| Term | Definition | Why it matters | Confused with |
|---|---|---|---|
| Account | Top level that contains workspaces, metastores, users and billing | Identities and Unity Catalog are managed here | Workspace |
| All-purpose compute | Cluster for interactive work by people | Higher DBU rate than job compute | Job compute |
| Autoscaling | Adds and removes workers between two limits | Reacts slowly for short jobs | Serverless scaling |
| Auto-termination | Stops idle compute | Easiest saving | Job timeout |
| Classic compute | VMs in your Azure subscription, managed by Databricks | You pay VMs and DBUs, network is yours | Serverless |
| Cluster policy (compute policy) | Limits and presets for creating clusters | Cost control without tickets | Usage policy |
| Control plane | Services run by Databricks: web app, scheduler, metadata | Does not process your tables on classic compute | Compute plane |
| Compute plane | Where data is processed | Classic: your network. Serverless: that of Databricks | Control plane |
| Databricks Connect | Client that runs Spark code from an IDE on remote compute | Debug locally with real data | Databricks CLI |
| DBU | Unit of processing capacity for billing | Price depends on the type of workload | Euro, rupee or hour |
| Dedicated access mode | Cluster for one user or one group | Needed for RDDs, R, some ML | Standard access mode |
| Driver | Process that plans and coordinates | `collect()` can overload it | Worker |
| Environment version | Fixed Python version and libraries on serverless | Repeatable runs | Databricks Runtime |
| Executor | Process on a worker that runs tasks | One per worker on Databricks | Worker (the VM) |
| Free Edition | Free, limited Databricks for learning | Enough for most labs | Trial of the full product |
| Init script | Script that runs when a cluster starts | Avoid; prefer libraries and policies | Job task |
| Job compute | Cluster that exists only for a job run | Cheaper, isolated | All-purpose compute |
| Lakeguard | Isolation of user code from the engine | Allows sharing and row filters | Firewall |
| Lakehouse | Tables with transactions on open files in a data lake | One copy for BI, ETL and AI | Data warehouse |
| LTS | Runtime version with long support | Choice for production | Newest runtime |
| Managed resource group | Azure group in which Databricks creates resources | Do not change or delete it | Your own resource group |
| Performance mode | Serverless job setting: optimised or standard | Standard is cheaper and starts later | Photon |
| Photon | Vectorised engine in C++ | Faster SQL and joins, higher DBU rate | AQE |
| Pool | Idle VMs that are ready | Faster start; Azure bills the VMs | Autoscaling |
| Runtime (DBR) | Spark with libraries and optimisations in one version | Determines features and defaults | Spark version |
| Serverless | Compute in the account of Databricks | No idle cost, less control | Azure Functions |
| Spark Connect | Protocol between client and Spark server | No RDDs, no `sparkContext` | Databricks Connect |
| Spot VM | Cheap capacity that Azure may take back | Good for repeatable stages | Reserved instance |
| SQL warehouse | Compute for SQL and BI | Scale up for size, out for users | Data warehouse as a product |
| Standard access mode | Cluster shared by isolated users | Default choice | Dedicated access mode |
| Workspace | Environment with notebooks, jobs and compute | Border for people and network | Unity Catalog catalog |

### Spark

| Term | Definition | Why it matters | Confused with |
|---|---|---|---|
| Accumulator | Counter that tasks add to | Can count twice after retries | Metric in the UI |
| Action | Call that starts execution, such as `count` or a write | Errors in data appear here | Transformation |
| ANSI mode | Strict SQL rules: errors instead of silent nulls | Default in Spark 4 | `STRICT` casts in other engines |
| AQE | Changes the plan during execution with real sizes | Joins, partition size, skew | Cost-based optimiser |
| Arrow | Columnar memory format | Fast exchange with pandas | Parquet (on disk) |
| Broadcast | Copy of a small table on each executor | Avoids a shuffle | Cache |
| Bucketing | Old fixed distribution by hash at writing | Replaced by liquid clustering | Partitioning |
| Catalyst | Optimiser that turns a query into a plan | Reads `EXPLAIN` for you | AQE |
| Checkpoint (RDD, DataFrame) | Stored data that cuts the lineage | Iterative algorithms | Streaming checkpoint |
| Coalesce | Reduces partitions without a shuffle | Can also slow down earlier steps | SQL function `coalesce` |
| DAG | Graph of steps without a cycle | Jobs and queries are DAGs | Sequence |
| DataFrame | Plan for a table with columns, evaluated late | Can be optimised | pandas DataFrame |
| Data skew | Some partitions much larger than others | One slow task | Spill |
| Dynamic file pruning | Skips files with keys found at run time | Star joins | Data skipping |
| Exchange | Shuffle or broadcast in a plan | Marks the expensive places | Stage |
| Job (Spark) | Work caused by an action | One action can cause several | Lakeflow job |
| Lazy evaluation | Nothing runs before an action | Allows optimisation of the whole | Slow execution |
| Lineage (Spark) | Steps by which a partition can be recalculated | Fault tolerance | Lineage in Unity Catalog |
| Narrow and wide | Without and with shuffle | Limits of stages | Few and many columns |
| Pandas UDF | Function on batches with Arrow | Faster than a simple Python UDF | Pandas API on Spark |
| Partition (Spark) | Part of the data for one task | Size decides speed and memory | Partition of a table |
| Predicate pushdown | Filter is evaluated at the source | Less data is read | Partition pruning |
| RDD | Old API of distributed objects | Not on serverless and standard compute | DataFrame |
| Salting | Random addition to a key against skew | Last resort | Hash for pseudonyms |
| Shuffle | Redistribution of data between tasks | Usually the most expensive step | Random order |
| Spill | Writing intermediate data to disk | Sign of partitions that are too large | Cache on disk |
| Stage | Tasks without a shuffle between them | Unit of analysis in the UI | Job |
| Task | Work on one partition with one core | Compare longest and median | Task in Lakeflow Jobs |
| Transformation | Step that only extends the plan | Nothing runs yet | Action |
| UDF | Own function | Hides logic from the optimiser | SQL function in Unity Catalog |
| Watermark | Limit for late events | Frees state, decides about loss | High-water mark for incremental loads |
| Window function | Calculation over related rows without grouping | Ranks, running totals | Time window in streaming |

### Delta Lake and storage

| Term | Definition | Why it matters | Confused with |
|---|---|---|---|
| ACID | Atomic, consistent, isolated, durable | Readers never see half a write | BASE |
| Auto compaction | Combines small files right after a write | Fewer small files | `OPTIMIZE` |
| Change data feed | Row-level changes between versions | Incremental consumers | CDC from a database |
| Checkpoint (Delta) | Summary of the log in Parquet | Fast reading of the table state | Streaming checkpoint |
| Clone, deep | Copy of data and metadata | Backup, migration | Shallow clone |
| Clone, shallow | Copy of metadata only | Quick tests | Backup |
| Column mapping | Logical names separate from physical ones | Rename and drop without a rewrite | Schema evolution |
| Commit | One JSON entry in the log, one version | Unit of a transaction | Git commit |
| Data skipping | Ignoring files with minimum and maximum | Main reason for layout work | Index |
| Deletion vector | List of deleted rows beside a file | Fast updates, physical removal later | Tombstone |
| Delta Lake | Open table format: Parquet and a log | Basis of the lakehouse | Delta Live Tables |
| External table | Table with a path that you manage | Dropping it leaves the files | Foreign table |
| Generated column | Column calculated from others at writing | Consistent derived values | Identity column |
| Iceberg | Other open table format | Many engines read it | Delta Lake |
| Identity column | Automatic number | Limits concurrent writes by default | Business key |
| Isolation level | Strictness for concurrent transactions | Default `WriteSerializable` | Access mode |
| Liquid clustering | Layout by keys that can be changed later | Recommended for new tables | Partitioning, Z-order |
| Log retention | How long the history remains | Limit for time travel | Deleted file retention |
| Managed table | Unity Catalog manages files and maintenance | Default choice | Managed Iceberg table |
| Optimistic concurrency | Write first, check for conflicts at commit | Retries instead of locks | Locking |
| `OPTIMIZE` | Combines files and applies clustering | Regular maintenance | `VACUUM` |
| Optimised writes | Shuffle before writing for larger files | Costs time per write | `OPTIMIZE` |
| Parquet | Columnar file format | Read only the columns you need | Delta Lake |
| Partitioning (table) | Folder per value | Only for very large tables with a clear filter | Liquid clustering |
| Predictive optimisation | Databricks runs maintenance on managed tables itself | Less own work | AQE |
| Protocol | Reader and writer version, features | Old clients may be locked out | Schema |
| `REORG ... APPLY (PURGE)` | Rewrites files without the deleted rows | Step for erasure | `VACUUM` |
| Row tracking | Stable ID per row | Incremental views, change feed | Identity column |
| Schema enforcement | Rejects data that does not fit | Protects the table | Schema evolution |
| Schema evolution | Adds columns with permission | Bronze yes, gold with review | Column mapping |
| Snapshot | State of a table in one version | Each query reads one | Snapshot table by day |
| Time travel | Query of an old version | Repair and comparison for days | SCD type 2 |
| Tombstone | Log entry "file removed" | `VACUUM` waits for it | Deletion vector |
| Transaction log | Folder `_delta_log` with all commits | The truth about the table | Audit log |
| `VACUUM` | Deletes old files that are not used | Ends time travel to these versions | `OPTIMIZE` |
| `VARIANT` | Type for semi-structured data | Flexible and faster than JSON text | `STRUCT` |
| Catalog commit | Commit of a table version that Unity Catalog coordinates | Condition for transactions over several tables | Commit file in the log |
| Z-order | Older sorting over several columns | Replaced by liquid clustering | Liquid clustering |

### Ingestion, streaming and pipelines

| Term | Definition | Why it matters | Confused with |
|---|---|---|---|
| Append flow | Flow that adds rows to a streaming table | Several sources, one target | Append mode |
| `AUTO CDC` | Declarative processing of changes, types 1 and 2 | Handles wrong order | Change data feed |
| Auto Loader | Incremental reading of new files | Exactly once per file | `COPY INTO` |
| Backfill | Later processing of history | Must not disturb the daily job | Full refresh |
| Backpressure | Input is faster than processing | Limits per batch | Skew |
| CDC | Capturing changes in a source database | Also shows deletions | Change data feed |
| Checkpoint (streaming) | Folder with offsets, state and commits | Heart of recovery | Delta checkpoint |
| Consumer lag | Distance behind the source | Best metric for streams | Latency of a batch |
| Continuous mode | Pipeline that keeps running | Costs all day | Real-time mode |
| Dead letter, quarantine | Place for bad records | Nothing disappears silently | Rescued data |
| Event Hubs | Messaging service in Azure, speaks Kafka | Partitions limit parallel reading | Event Grid |
| Event log | Record of a pipeline: progress, quality | Query with SQL | Audit log |
| Event time | When it happened | Correct for windows | Processing time |
| Exactly once | Each record has an effect once | Needs an idempotent sink | Delivered once |
| Expectation | Quality rule in a pipeline | Warn, drop or fail | `CHECK` constraint |
| Flow | Process that loads a target in a pipeline | Has its own progress | Task |
| `foreachBatch` | Runs your code per micro-batch | `MERGE` from a stream; at least once | `foreach` |
| Full refresh | Deletes and calculates again | Danger if the source has lost data | Refresh |
| Idempotent | Repeating has no further effect | Makes retries safe | Deterministic |
| Lakeflow Connect | Managed connectors for databases and SaaS | Less own code | Lakehouse Federation |
| Lakeflow pipelines | Declarative pipelines, formerly DLT | Recommended for most ETL | Lakeflow Jobs |
| Late data | Event that arrives after its time | Watermark decides | Out-of-order data within the limit |
| Materialized view | Stored result that is kept correct | Gold tables | Streaming table |
| Micro-batch | Small batch of a stream | Default execution | Real-time mode |
| Offset | Position in a partition of the source | Progress and proof | Sequence number of the business |
| Output mode | Append, update, complete | Must fit the sink | Write mode |
| Real-time mode | Processing without waiting for batches | Latency below a second | Continuous pipeline mode |
| Rescued data | Column with values that did not fit | No loss at schema changes | Quarantine |
| RocksDB | Embedded store for state | State larger than memory | Lakebase |
| Sequence column | Decides which change is newer | Must rise and be unique per key | Arrival time |
| Sink | Target outside the pipeline, such as Kafka | At least once | Streaming table |
| State | Data that a stream remembers between batches | Must have a limit | Checkpoint |
| Streaming table | Delta table with incremental flows | Bronze and CDC targets | Materialized view |
| Trigger | When a batch or job starts | Cost against latency | Alert |
| Triggered mode | Pipeline processes and stops | Cheap default | `availableNow` |
| Write-ahead log | Plan of a batch is stored before it runs | Makes repetition exact | Delta log |
| Capture (Event Hubs) | Automatic copy of all events to storage as Avro | Second source after expired retention | Checkpoint |
| Outbox | Table of messages that a separate sender works through | A replay sends nothing twice | Queue |
| Rewind | Returns tables, offsets and state of a pipeline to an earlier point (Beta) | Repair after a wrong transformation | Full refresh |
| System change number (SCN) | Increasing number of a commit in Oracle | Orders snapshot and changes | Timestamp |
| Zerobus | Direct writing of rows into tables by API | No message bus needed | Event Hubs |

### Orchestration, modelling and quality

| Term | Definition | Why it matters | Confused with |
|---|---|---|---|
| Additive measure | May be summed over all dimensions | Revenue | Semi-additive |
| Alert (SQL) | Query with a limit and a notification | Checks data, not jobs | Job notification |
| Bitemporal | Business time and system time | "What did we believe then?" | SCD type 2 |
| Conformed dimension | Same dimension for several facts | Comparable reports | Copied dimension |
| Data contract | Agreement on schema, meaning, freshness | Stops silent changes | Schema |
| Data profiling | Statistics of a table over time, formerly Lakehouse Monitoring | Finds drift | Expectations |
| Data vault | Hubs, links and satellites | Many sources, history, audit | Star schema |
| Dimension | Describes: customer, product | Filter and group | Fact |
| Fact table | Events or measurements at one grain | Sums | Dimension |
| Fan-out | Join multiplies rows | Wrong revenue | Skew |
| For Each task | Runs a task for each element | Portions with own repair | Loop in a notebook |
| Freshness | Age of the newest data | First promise to users | Latency of a query |
| Grain | What one row means | First decision of a model | Clustering key |
| If/Else task | Branch in a job | Skip work without data | Run-if |
| Late-arriving dimension | Fact comes before its dimension | Placeholder row, correct later | Late event |
| Medallion | Bronze, silver, gold | Clear task per layer | Dev, test, prod |
| Metric view | Central definition of measures and dimensions | One number for all | Materialized view |
| One Big Table | Everything joined in one table | Fast to read, hard to maintain | Star schema |
| Repair run | Runs failed tasks of a job again | Saves time | New run |
| Run-if condition | Rule whether a task starts | Clean-up after errors | If/Else |
| SCD type 1 | Overwrites | No history | Type 2 |
| SCD type 2 | New row per change with validity | History | Time travel |
| Semi-additive measure | Not summed over time | Stock, balance | Non-additive |
| SLA, SLO, SLI | Contract, target, measurement | Discuss with numbers | Each other |
| Star schema | Facts in the middle, dimensions around | Easy for BI | Snowflake schema |
| Surrogate key | Artificial key of a dimension row | Needed for type 2 | Business key |
| Task value | Small value from one task to the next | Dynamic jobs | Job parameter |
| Golden data set | Stored inputs with expected outputs of the old system | Test for a code migration | Gold table |
| Publish marker | Entry that makes a complete batch visible | Several tables change together for readers | Job status |
| Write, audit, publish | Check before the data becomes visible | No wrong numbers | Quality gate afterwards |

### Governance and security

| Term | Definition | Why it matters | Confused with |
|---|---|---|---|
| ABAC | Rights by attributes such as tags | One policy for many tables | RBAC |
| Access connector | Azure resource with a managed identity | Way to your storage | Storage credential |
| Anonymisation | No way back to the person | Outside privacy law, hard to reach | Pseudonymisation |
| Audit log | Who did what and when | `system.access.audit` | Delta history |
| `BROWSE` | See metadata without data | Finding data | `SELECT` |
| Catalog | First level in Unity Catalog | Unit of isolation | Metastore |
| Catalog binding | Catalog visible only in certain workspaces | Protects production | Grant |
| Clean room | Common analysis without showing raw data | Partners | OpenSharing |
| Column mask | Function that changes the output of a column | Personal data | Encryption |
| Credential vending | Short-lived access to exactly one path | No storage keys for people | Secret scope |
| Customer-managed key | Encryption key in your Key Vault | You can withdraw access | Column encryption |
| Egress control | Limits outgoing connections | Against data loss | Ingress |
| External location | Path with a storage credential | Rights on paths | External table |
| Foreign catalog | Mirror of an external database | Federation | External table |
| Governed tag | Tag with controlled values at account level | Basis for ABAC | Free tag, Azure tag |
| k-anonymity | Each combination fits at least k people | Release of statistics | Masking |
| Lakehouse Federation | Query other systems without a copy | Quick access, small amounts | Lakeflow Connect |
| Least privilege | Only the rights that are needed | Limits damage | Read-only for all |
| Lineage (Unity Catalog) | Which tables and columns depend on which | Impact analysis | Lineage in Spark |
| Managed identity | Azure identity without a secret | First choice | Service principal with a secret |
| Metastore | Top container of Unity Catalog, one per region | Shared by workspaces | Hive metastore |
| NCC | Network configuration for serverless | Private endpoints from serverless | VNet injection |
| Network security perimeter | Azure border around PaaS services | Allows serverless by service tag | Firewall |
| NSG | Rules for traffic in a subnet | Databricks sets required ones | Azure Firewall |
| OIDC federation | External system proves its identity without a secret | CI/CD | Personal access token |
| OpenSharing | Open protocol for sharing tables, formerly Delta Sharing | Partners without a copy | Federation |
| Private Link | Private address for a service | No public way | VNet injection |
| Pseudonymisation | Replaced by a key that can be resolved | Still personal data | Anonymisation |
| Row filter | Function that decides per row | Regions, clients | `WHERE` in a view |
| SCIM | Synchronises users and groups | Automatic removal | SSO |
| Secure cluster connectivity | Nodes without public addresses | Standard | Private Link |
| Service credential | Identity for other cloud services | No secrets in code | Storage credential |
| Service principal | Identity for programs | Jobs do not depend on people | Managed identity |
| Storage credential | Identity for cloud storage in Unity Catalog | Basis of external locations | External location |
| System tables | Catalog `system` with usage, audit, lineage | Cost and control with SQL | `information_schema` |
| Unity Catalog | Governance for data and AI | Centre of the platform | Hive metastore |
| VNet injection | Workspace compute in your own network | Control of ways | Private Link |
| Volume | Governed place for files | Landing, libraries, documents | DBFS |

### SQL, BI and serving

| Term | Definition | Why it matters | Confused with |
|---|---|---|---|
| AI/BI dashboard | Built-in dashboards | Simple reports near the data | Genie |
| DirectQuery | Power BI asks the warehouse each time | Current, rights per user possible | Import mode |
| Disk cache | Copies of files on local SSD | Speeds up repeated reads | Spark cache |
| Genie | Questions in plain language | Needs curated tables | A general chatbot |
| Import mode | Power BI keeps a copy | Fast, but rights of the database do not apply | DirectQuery |
| Intelligent workload management | Serverless warehouse predicts and distributes queries | Less queueing | Autoscaling |
| Lakebase | Managed Postgres in the platform | Applications with keys and transactions | SQL warehouse |
| Pro and Classic warehouse | Older types in your network | Slower start | Serverless warehouse |
| Query history | All queries with times | First stop for complaints | Audit log |
| Query profile | Operators with time, rows, memory | Finds the cause | `EXPLAIN` |
| Result cache | Answer of an identical query | Free and immediate | Disk cache |
| Semantic layer | Business definitions above tables | One truth | Gold layer |
| Collation | Rule for comparing text | Case and trailing spaces after a migration | Encoding |
| Range join | Join on a condition between values, without equality | Needs bins, or it compares all pairs | Window function |
| Stored procedure | SQL script stored in Unity Catalog and started with `CALL` | Target for old T-SQL procedures | User-defined function |
| Synced table | Unity Catalog table copied to Lakebase | Serving of gold | Foreign table |

### Machine learning and generative AI

| Term | Definition | Why it matters | Confused with |
|---|---|---|---|
| Agent | Model that chooses and calls tools | Rights and limits per tool | Chatbot |
| AI functions | SQL functions such as `ai_classify`, `ai_extract`, `ai_query` | AI in pipelines | Model serving |
| AI Search | Vector and keyword search, formerly Vector Search | Retrieval for RAG | SQL `LIKE` |
| Champion, challenger | Current and candidate model by alias | Safe change | Staging, production |
| Chunk | Part of a document for search | Quality of retrieval | Token |
| Concept drift | Relation between input and result changes | Train again | Data drift |
| Data drift | Distribution of input changes | Warning, not proof | Concept drift |
| Embedding | Vector that represents meaning | Similar things are close | Encryption |
| Endpoint | Address that answers requests of a model | Cost while running | Job |
| Experiment, run | Container and single training in MLflow | Repeatability | Job run |
| Feature | Input variable of a model | Same definition for training and serving | Column |
| Feature store | Management of features | Against skew between training and serving | Gold layer |
| Groundedness | Is the answer supported by the sources? | Against invention | Correctness |
| Hallucination | Convincing but false answer | Retrieval, checks | Error of search |
| Hybrid search | Combination of vector and keywords | Product codes and meaning | Reranking |
| Inference table | Log of requests and answers of an endpoint | Monitoring | Training data |
| Label leakage | Training contains knowledge from the future | Too good to be true | Overfitting |
| MCP | Protocol by which agents use tools | Standard connection | REST API |
| MLflow | Tracking, models, evaluation, traces | Used in the whole life cycle | Airflow |
| Model registry | Versions of models in Unity Catalog | Rights and aliases | Experiment |
| Point-in-time join | Only what was known at that time | Against leakage | Join on the newest value |
| Precision, recall | Share of correct alarms, share of cases found | Rare events | Accuracy |
| Prompt injection | Instruction hidden in data | Limits on tools | Jailbreak by the user |
| RAG | Search first, then answer with the sources | Current, with rights | Fine-tuning |
| Reranking | Second, more exact sorting of results | Better top 5 | Hybrid search |
| Token | Part of a word, unit of cost | Estimate cost | Word |
| Training-serving skew | Features calculated differently | Silent loss of quality | Data skew |
| Unity Gateway | Central control for models and tools, formerly AI Gateway | Limits, budget, logs | Unity Catalog |

### Deployment, operation and cost

| Term | Definition | Why it matters | Confused with |
|---|---|---|---|
| Artifact | Built package, for example a wheel | Same version everywhere | Notebook |
| Bundle | Project with resources as YAML, formerly Asset Bundle | Deployment as code | Terraform module |
| Blue-green | New version beside the old one, then switch | Quick way back | Canary |
| Chargeback, showback | Bill cost to teams, or only show it | Changes behaviour | Budget |
| CI/CD | Automatic test and deployment | No changes by hand | Git |
| Budget | Limit with an alert | Does not stop anything | Quota |
| Git folder | Repository in the workspace, formerly Repos | Work with branches | Bundle deployment |
| Incident | Interruption with effect on users | Contain first, then search for the cause | Bug |
| Observability | Understanding the state from outside | Health, freshness, cost | Monitoring only |
| Runbook | Steps for an emergency | Usable when tired | Documentation |
| RPO | Maximum loss of data in time | Determines replication | RTO |
| RTO | Maximum time until operation | Determines the second environment | RPO |
| `run_as` | Identity under which a job runs | Service principal in production | Creator |
| Target | Environment in a bundle | Dev, prod | Catalog |
| Architecture decision record (ADR) | One page with a decision, its alternatives and its price | Reasoning survives a change of people | Design document |
| Genie Migrate | Assistant that converts SQL and ETL code, with parts in Beta | Speed for simple code | Data transfer tool |
| Little's law | Number in the system = arrival rate × time | Size of warehouses and pools | Amdahl's law |
| Terraform | Infrastructure as code | Workspaces, networks, catalogs | Bundle |
| Usage policy | Assigns serverless cost to teams by tags | Cost allocation | Compute policy |

## Old and new names

Interviewers, old code and most articles still use the names on the left. Understand both, and use the current one.

| Old name | Current name (December 2026) | In code |
|---|---|---|
| Delta Live Tables (DLT) | Lakeflow pipelines, Lakeflow Spark Declarative Pipelines | `from pyspark import pipelines as dp` instead of `import dlt` |
| `APPLY CHANGES INTO` | `AUTO CDC INTO` | `dp.create_auto_cdc_flow` instead of `dlt.apply_changes` |
| `LIVE.table`, `target` | Table name with schema, `schema` | Remove the prefix `LIVE.` |
| Databricks Workflows, Jobs | Lakeflow Jobs | Unchanged API |
| Databricks Asset Bundles (DAB) | Declarative Automation Bundles | Still `databricks bundle` |
| Repos | Git folders | – |
| Delta Sharing | OpenSharing | – |
| Vector Search | AI Search | `databricks.ai_search.client` |
| AI Gateway | Unity Gateway | – |
| Genie spaces | Genie Agents | Bundle resource `genie_agent` |
| Lakehouse Monitoring | Data profiling | – |
| Feature Store workspace tables | Feature engineering in Unity Catalog | – |
| Shared access mode | Standard access mode | `USER_ISOLATION` in some APIs |
| Single user access mode | Dedicated access mode | `SINGLE_USER` in some APIs |
| Data plane | Compute plane | – |
| Azure Active Directory | Microsoft Entra ID | – |
| Synapse Link and Synapse Spark | Often replaced by Fabric or Databricks | – |
| Mounts, `/mnt` | External locations and volumes | `/Volumes/catalog/schema/volume` |
| DBFS root | Workspace files and volumes | Not in new workspaces |
| `hive_metastore` | Unity Catalog | Three-level names |
| Z-order, partitioning | Liquid clustering | `CLUSTER BY` |
| `spark.databricks.delta.preview` flags | Table features | `TBLPROPERTIES` |
| `trigger(once=True)` | `trigger(availableNow=True)` | – |
| `ignoreChanges` | `skipChangeCommits` or change data feed | – |
| `dbutils.fs` with paths of accounts | Volumes, Unity Catalog | – |
| Personal access tokens in CI | OIDC workload identity federation | `DATABRICKS_AUTH_TYPE=github-oidc` |
| UniForm | Iceberg reads | – |
| Azure Purview | Microsoft Purview | – |

## The last 24 hours

Read this sheet once in the evening and once in the morning. Learn nothing new.

### Twenty sentences that you can say without thinking

1. A lakehouse is open files in your storage with a transaction log on top.
2. Unity Catalog lives at account level, one metastore per region, and gives short-lived access to paths.
3. A shuffle ends a stage; a partition is the work of one task.
4. AQE changes the join, the number of partitions and skewed partitions during execution.
5. One slow task means skew. All tasks with spill means partitions that are too large.
6. Delta writes files first and commits last; the log decides what exists.
7. Liquid clustering for new tables; partitions only for very large tables with a clear reason.
8. `VACUUM` deletes old files, `OPTIMIZE` builds better ones.
9. Exactly once means: a source that can be read again, a checkpoint and an idempotent sink.
10. The watermark is the highest event time minus the delay, and it never moves back.
11. A streaming table processes each row once; a materialized view is always correct.
12. `AUTO CDC` needs a key and a sequence, and handles the wrong order.
13. Name the grain before you name a column.
14. Three rights to read a table: use the catalog, use the schema, select.
15. ABAC: the policy follows the tag, and the table owner cannot remove it.
16. Erasure is delete, purge, vacuum, and then all copies.
17. Serverless reaches private storage through an NCC, not through your VNet.
18. Scale a warehouse up for large queries and out for many users.
19. Production is deployed by a pipeline and runs as a service principal.
20. A green job says nothing about correct data; freshness and volume do.

### Numbers

| Value | Number |
|---|---|
| Default retention of deleted files | 7 days |
| Default history of the log | 30 days |
| Columns with statistics by default | 32 |
| Liquid clustering keys | up to 4 |
| Broadcast limit, hard | 8 GB |
| Default file split | 128 MB |
| Smallest subnets for VNet injection | two × `/26` |
| Queries at the same time per warehouse cluster | about 10 |
| 1 million events per day | about 12 per second |
| 1 billion events per day | about 11,600 per second |

### Your material

- [ ] Self-introduction in 90 seconds
- [ ] Capstone in 2 and in 10 minutes
- [ ] Eight stories, each with a decision, a number and a learning
- [ ] One architecture that you can draw in 3 minutes
- [ ] Three numbers for the negotiation: target, minimum, walk away
- [ ] Five questions for the company

### In the interview

- Repeat the question in your own words, then answer in one sentence, then explain.
- If you do not know something: "I have not used this. I would expect it to work like X, and I would check Y." Never invent.
- In SQL: say the grain, ask about nulls and duplicates, write, test with a small example.
- In system design: requirements and sizing first; decide, and name the price of your decision.
- If you notice an error, say it: "I want to correct my second point." This is a plus.
- At the end, ask one question that shows that you have listened.

### In the morning

Eat something, test the camera and the microphone, put water and paper beside you, close all other programs. Solve one easy SQL problem to warm up. Then stop. You have prepared for 30 days; ten more minutes change nothing.
