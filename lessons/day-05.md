# Day 5: Delta Lake internals

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 9–10, Python 9–10), 15 min speaking practice

## Outcomes

You can explain how Delta provides ACID on object storage by describing the log itself, predict when two writers conflict, write a correct idempotent `MERGE`, and choose correctly between history, Change Data Feed and clones.

## Why it matters

Delta is the foundation of every table on the platform. "How does Delta provide ACID?" is close to guaranteed in an interview, and most candidates stop at "it has a transaction log". The next three questions are where offers are made.

## Lesson

### What a Delta table is

```text
/orders/
  _delta_log/
     00000000000000000000.json      <- commit 0
     00000000000000000001.json      <- commit 1
     00000000000000000010.checkpoint.parquet
     _last_checkpoint
  part-0001-....snappy.parquet      <- data files (immutable)
  part-0002-....snappy.parquet
  deletion_vector_....bin           <- marks deleted rows
```

A Delta table is a set of **immutable Parquet files** plus an **ordered log** that says which of those files belong to the table. Files in the folder that the log does not reference are invisible.

Each commit is a JSON file containing actions:

| Action | Meaning |
|---|---|
| `add` | This file is now part of the table (with row count, min, max and null counts per column) |
| `remove` | This file is no longer part of the table (a tombstone; the file still exists) |
| `metaData` | Schema, partitioning, properties |
| `protocol` | Minimum reader and writer versions and table features |
| `txn` | Application ID and version, used for idempotent streaming writes |
| `commitInfo` | Who, when, which operation |

**Reading** means: find the latest checkpoint, replay the JSON commits after it, and obtain the list of active files. Then use per-file min and max values to skip files, and read the rest.

**Checkpoints** are Parquet summaries of the state so far. Without them, a reader would replay every commit since creation.

### How each ACID property is achieved

- **Atomicity.** Data files are written first and are invisible. The transaction becomes real only when its single JSON commit file appears. If the job dies midway, no commit exists, so readers see nothing.
- **Consistency.** Schema enforcement and constraints are checked before commit.
- **Isolation.** Readers use a snapshot: the file list at the version they started with. Files are immutable, so later writers cannot disturb them.
- **Durability.** Files and log are in ADLS, which replicates them.

Atomic commit depends on one primitive: **only one writer can create version N**. ADLS Gen2 supports an atomic "create if it does not exist" operation. With the newer **catalog commits** feature, Unity Catalog coordinates the commit instead of the file system, which also enables multi-statement transactions across tables. It is off by default, although automatic upgrades can turn it on.

### Optimistic concurrency control

Delta assumes that conflicts are rare:

1. Read the current version, for example 41.
2. Do the work and write new data files.
3. Try to commit version 42.
4. If somebody else already created 42, check whether their changes conflict with what you read. If not, retry as 43. If they do, fail.

*Python · Tested*

```python
class ToyDelta:
    """A teaching model of the Delta log: immutable files + ordered commits + optimistic concurrency."""
    def __init__(self): self.log = []                         # list of (adds, removes)

    def snapshot(self, version=None):
        files = set()
        for adds, removes in self.log[: len(self.log) if version is None else version + 1]:
            files = (files - removes) | adds
        return files

    def commit(self, read_version, adds=frozenset(), removes=frozenset()):
        for theirs_add, theirs_removed in self.log[read_version + 1:]:   # commits I did not see
            if theirs_removed & removes:                                 # we both rewrote the same file
                raise RuntimeError("ConcurrentModification: file already rewritten")
        self.log.append((set(adds), set(removes)))
        return len(self.log) - 1

t = ToyDelta()
v0 = t.commit(-1, adds={"f1", "f2"})
print("append during another write :", t.commit(v0, adds={"f3"}), t.commit(v0, adds={"f4"}))
t.commit(3 - 1, adds={"f1b"}, removes={"f1"})           # writer A rewrites f1
try:
    t.commit(2, adds={"f1c"}, removes={"f1"})           # writer B read the same version, same file
except RuntimeError as e:
    print("writer B:", e)
print("current files :", sorted(t.snapshot()))
print("time travel v0:", sorted(t.snapshot(0)))
```

**Output (from an actual run)**

```text
append during another write : 1 2
writer B: ConcurrentModification: file already rewritten
current files : ['f1b', 'f2', 'f3', 'f4']
time travel v0: ['f1', 'f2']
```

Two appends never conflict. Two rewrites of the same file do. Time travel is only "replay the log up to an earlier version".

### Isolation levels

| Level | Guarantee | Trade-off |
|---|---|---|
| WriteSerializable (default) | Writes are serialisable; a reader may see a state that does not match history order | Higher concurrency |
| Serializable | Reads and writes are serialisable | More conflicts |

Under the default, a long `DELETE` can commit after a concurrent `INSERT` and not remove the newly inserted rows, even if they match the condition. Set `delta.isolationLevel = 'Serializable'` only where that matters.

### Row-level concurrency

Without help, two `MERGE` operations that touch different rows in the same file conflict. **Row-level concurrency** detects changes per row. It is automatic on Runtime 14.3 LTS and above when the table has **deletion vectors enabled and is not partitioned**. This is one of the strongest arguments for liquid clustering over partitioning on tables with many writers.

### Copy-on-write and deletion vectors

Files are immutable. Changing one row in a 1 GB file originally meant rewriting 1 GB. This is **copy-on-write**, and it causes write amplification.

A **deletion vector** is a small bitmap that says "row 5,017 of this file is deleted". `DELETE`, `UPDATE` and `MERGE` write the bitmap and append the new row versions to a new file. Reads apply the bitmap. This is **merge-on-read**.

Consequences to mention in an interview:

- Reads do slightly more work until `OPTIMIZE` or another rewrite removes the deleted rows.
- The "deleted" data is **physically still in the file**. For legal erasure you need `REORG TABLE ... APPLY (PURGE)` and then `VACUUM` (Day 16).
- Enabling it upgrades the table protocol, so old clients can no longer read the table.

### MERGE

`MERGE` finds matches between a source and a target and applies inserts, updates and deletes in one atomic commit.

*SQL · Not executed here*

```sql
MERGE INTO kirana_dev.silver.customers AS t
USING (
  SELECT * FROM kirana_dev.bronze.customer_changes
  QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY seq DESC) = 1   -- one row per key
) AS s
ON t.customer_id = s.customer_id
WHEN MATCHED AND s.op = 'DELETE' AND s.seq > t.seq THEN DELETE
WHEN MATCHED AND s.seq > t.seq THEN UPDATE SET t.city = s.city, t.seq = s.seq
WHEN NOT MATCHED AND s.op <> 'DELETE' THEN INSERT (customer_id, city, seq) VALUES (s.customer_id, s.city, s.seq);
```

Three details matter:

1. **Deduplicate the source.** If two source rows match one target row, Delta raises an error, because the result would be ambiguous.
2. **Compare sequence numbers.** `s.seq > t.seq` makes reruns and late events harmless. This is what makes the merge idempotent.
3. **Deletes lose their sequence.** After a hard delete, a late older update arrives, finds no match and is inserted, so the customer returns from the dead. Keep a soft-delete flag with its sequence, or use `AUTO CDC` (Day 12), which handles this.

**How MERGE performs.** It first joins source and target to find the files that contain matches, then rewrites or marks those files. Cost depends on how many target files must be examined. Add a condition that prunes files, such as `AND t.order_date >= current_date() - 7`, or cluster the target by the merge key.

### Schema enforcement and evolution

Delta rejects a write whose columns or types do not match. That is **enforcement**. To allow new columns deliberately, use **evolution**:

*SQL · Not executed here*

```sql
INSERT WITH SCHEMA EVOLUTION INTO target SELECT * FROM source;
MERGE WITH SCHEMA EVOLUTION INTO target t USING source s ON t.id = s.id
  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
```

In PySpark, use `.option("mergeSchema", "true")`. The option `overwriteSchema` replaces the schema during a full overwrite. **Column mapping** allows renaming and dropping columns without rewriting files. **Type widening** allows changes such as `INT` to `BIGINT`.

Do not turn evolution on everywhere. In bronze it is useful. In gold, an unexpected column should stop the pipeline, because someone's report depends on that contract.

### Time travel, history and VACUUM

*SQL · Not executed here*

```sql
DESCRIBE HISTORY kirana_dev.silver.orders;
SELECT * FROM kirana_dev.silver.orders VERSION AS OF 12;
SELECT * FROM kirana_dev.silver.orders TIMESTAMP AS OF '2026-11-01';
RESTORE TABLE kirana_dev.silver.orders TO VERSION AS OF 12;
```

Two retention settings limit this:

| Property | Default | Governs |
|---|---|---|
| `delta.deletedFileRetentionDuration` | 7 days | How long removed data files survive `VACUUM` |
| `delta.logRetentionDuration` | 30 days | How long log entries are kept |

After `VACUUM`, versions older than 7 days cannot be read even though history still lists them. **Time travel is not a backup.** It does not protect against dropping the storage account, and it has a short window.

Never lower retention to zero to save space. A long-running query or a streaming reader may still need those files, and it will fail with a missing file error.

### Change Data Feed

**Change Data Feed (CDF)** exposes row-level changes between versions, with `_change_type`, `_commit_version` and `_commit_timestamp`.

*SQL · Not executed here*

```sql
SELECT * FROM table_changes('kirana_dev.silver.customers', 15, 20);
```

There are now two implementations:

| | Legacy CDF | Automatic CDF |
|---|---|---|
| How | Writes change files during each update or merge | Computes changes at read time using row tracking |
| Setup | `delta.enableChangeDataFeed = true` per table | Any table that meets the requirements; the documentation ties it to row tracking and recent runtimes |
| Cost | Extra writes and storage | Extra work on read |

Both use the same `table_changes()` and `readChangeFeed` APIs. CDF answers "which rows changed?" cheaply. It does not store history for ever, because `VACUUM` removes old change data.

### Clones

- **Deep clone** copies data and metadata. Use it for backups or migrations. Rerunning it copies only the changes.
- **Shallow clone** copies only metadata and points at the source's files. Use it to create a test copy of a 10 TB table in seconds.

### Delta and Iceberg

Both store Parquet plus metadata. Databricks supports managed tables in both formats. A Delta table can also expose Iceberg metadata through **UniForm** ("Iceberg reads"), so that Snowflake or Trino can read the same files without a copy. Choose by the engines that must *write*: if everything writes from Databricks, use Delta; if several engines write through an Iceberg catalog, use managed Iceberg.

## Learn by example

**Problem.** The payments provider resends the last 24 hours of payments every hour. KiranaKart must hold each payment once, with its latest status.

**Naive solution.** `INSERT INTO silver.payments SELECT * FROM batch`, with `SELECT DISTINCT` in reports.

**What goes wrong.** The table grows 24 times faster than it should. `DISTINCT` does not help when a payment changes from `PENDING` to `SUCCESS`, because the rows differ.

**Improved solution.** An idempotent upsert with file pruning. The logic below was tested on DuckDB, whose `MERGE` syntax is close to Databricks SQL:

*SQL · Tested on DuckDB*

```sql
CREATE TABLE payments_t (payment_id INT, status VARCHAR, amount DECIMAL(10,2), updated_ts TIMESTAMP);
INSERT INTO payments_t VALUES (1, 'PENDING', 100, '2026-11-01 10:00'), (2, 'SUCCESS', 250, '2026-11-01 10:05');
CREATE TABLE batch AS SELECT * FROM (VALUES
  (1, 'PENDING', 100, TIMESTAMP '2026-11-01 10:00'),
  (1, 'SUCCESS', 100, TIMESTAMP '2026-11-01 10:02'),
  (2, 'PENDING', 250, TIMESTAMP '2026-11-01 10:01'),
  (3, 'FAILED',   80, TIMESTAMP '2026-11-01 10:06')) v(payment_id, status, amount, updated_ts);
MERGE INTO payments_t t
USING (SELECT * FROM batch QUALIFY ROW_NUMBER() OVER (PARTITION BY payment_id ORDER BY updated_ts DESC) = 1) s
ON t.payment_id = s.payment_id
WHEN MATCHED AND s.updated_ts > t.updated_ts THEN UPDATE SET status = s.status, updated_ts = s.updated_ts
WHEN NOT MATCHED THEN INSERT VALUES (s.payment_id, s.status, s.amount, s.updated_ts);
SELECT payment_id, status, amount FROM payments_t ORDER BY payment_id;
```

**Output (from an actual run)**

| payment_id | status | amount |
|---|---|---|
| 1 | SUCCESS | 100.00 |
| 2 | SUCCESS | 250.00 |
| 3 | FAILED | 80.00 |

Payment 1 moved forward. Payment 2 kept `SUCCESS`, although the batch carried an older `PENDING`. Running it again changes nothing.

## Lab: read the log yourself

1. Create a table and make several changes:

*SQL · Not executed here*

```sql
CREATE OR REPLACE TABLE kirana_dev.practice.t1 (id INT, v STRING);
INSERT INTO kirana_dev.practice.t1 SELECT id, 'a' FROM range(1000);
UPDATE kirana_dev.practice.t1 SET v = 'b' WHERE id = 7;
DELETE FROM kirana_dev.practice.t1 WHERE id < 5;
DESCRIBE HISTORY kirana_dev.practice.t1;
DESCRIBE DETAIL  kirana_dev.practice.t1;
```

2. In `operationMetrics`, find `numDeletionVectorsAdded` and `numCopiedRows`. Explain why the update did not rewrite 1,000 rows.
3. Query `VERSION AS OF 1`, then `RESTORE` to it. Look at history again: restore is a **new** commit, not a deletion of commits.
4. Try inserting a row with an extra column, then repeat it with schema evolution.
5. **Check:** you can state what each version contains without running a query.
6. **Clean up:** `DROP TABLE kirana_dev.practice.t1;`

## Decision table

| Need | Use | Not |
|---|---|---|
| Undo a bad write from this morning | `RESTORE` | Rebuilding from source |
| Feed changed rows to the next table | Change Data Feed, or a materialized view | Comparing full snapshots |
| Seven years of audit history | SCD Type 2 table or append-only history | Time travel |
| Test on production-size data | Shallow clone | Copying the table |
| Cross-region copy | Deep clone or managed DR | Shallow clone |
| Many concurrent small updates | Deletion vectors, no partitions, row-level concurrency | Partitioned copy-on-write table |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| `ConcurrentAppendException` or a similar conflict | Two writers read and changed overlapping data | Row-level concurrency, narrower conditions, retry with backoff |
| Merge error: multiple source rows matched | Duplicate keys in the source | Deduplicate with `ROW_NUMBER` |
| Reader fails: file does not exist | `VACUUM` with too short a retention | Keep at least 7 days; extend for long streams |
| Table has 100,000 files of 1 MB | Frequent small writes | `OPTIMIZE`, predictive optimisation, larger micro-batches |
| Deleted customer data found in storage | Deletion vectors and time travel kept it | `REORG ... APPLY (PURGE)`, then `VACUUM` |
| External tool cannot read the table | Reader protocol was upgraded by a new feature | Upgrade the client, use Iceberg reads, or drop the feature where supported |

## Check yourself

**1. (Recall) What are the main actions in a Delta commit?** `add`, `remove`, `metaData`, `protocol`, `txn` and `commitInfo`.

**2. (Recall) What is a checkpoint for?** To give readers the table state without replaying every commit.

**3. (Recall) What are the default retention periods for deleted files and log?** 7 days and 30 days.

**4. (Applied) Two jobs append to the same table at the same time. Do they conflict?** No. Blind appends do not conflict under the default isolation level.

**5. (Applied) Why does `UPDATE` with deletion vectors write less?** It marks the old row in a bitmap and writes only the new row version, without copying the whole file.

**6. (Applied) `VERSION AS OF 3` fails, but `DESCRIBE HISTORY` shows version 3. Why?** Its data files were removed by `VACUUM`. History comes from the log, which is retained longer.

**7. (Scenario) A streaming job was stopped for 10 days and now fails on a Delta source. Explain and fix.** The files or change data it needed were vacuumed after 7 days. Restart from a fresh snapshot, or reprocess, and raise retention above the longest outage you must tolerate.

**8. (Scenario) A MERGE got slower every week. What do you check?** Target growth without file pruning, small files, and whether the merge key matches the clustering key. Look in the query profile at files read against files pruned.

## Interview questions

**1. How does Delta provide ACID on object storage?**
*Strong answer:* "Data files are immutable and written first. A transaction is one JSON file in the log, created atomically, so only one writer can own a version. Readers replay the log from the last checkpoint and work on a fixed list of files, which gives snapshot isolation. Writers use optimistic concurrency: on a collision they check for a logical conflict, then either retry at the next version or fail."
*Follow-up:* "What if the job dies after writing data but before the commit?" The files are orphans, invisible to readers, and `VACUUM` removes them.
*Weak answer:* "It has a transaction log called `_delta_log`."

**2. Explain deletion vectors and their downside.**
*Strong answer:* "They turn updates and deletes from copy-on-write into merge-on-read by storing a bitmap of removed rows. Writes become much cheaper. The costs are small read overhead until files are compacted, a protocol upgrade that locks out old readers, and the fact that deleted data stays on disk, which matters for privacy law."
*Follow-up:* "How do you physically remove it?" `REORG TABLE ... APPLY (PURGE)`, then `VACUUM` after the retention period.
*Weak answer:* "They make deletes faster."

**3. How do you make a pipeline idempotent?**
*Strong answer:* "A rerun must give the same result. Options in order: overwrite a deterministic slice with `INSERT ... REPLACE WHERE`; `MERGE` on a business key with a sequence check; or, for streaming, use checkpoints and `txnAppId` with `txnVersion` in `foreachBatch`. I choose based on whether the source sends full slices or changes."
*Follow-up:* "Is plain append ever idempotent?" Only with a transactional guard, such as streaming checkpoints or `txnVersion`.
*Weak answer:* "I delete the data and load it again", without saying whether those two steps are atomic.

**4. Time travel or SCD Type 2 for history?**
*Strong answer:* "Time travel is an operational feature: undo, debugging and reproducibility over days. SCD2 is a business feature: history that must be queryable for years, with validity dates and joins at a point in time. Raising retention to seven years to avoid SCD2 would keep every rewritten file and make storage cost grow quickly."
*Follow-up:* "How would you reproduce a report from last quarter?" Store the report's inputs or a snapshot table, or use SCD2 with an as-of date.
*Weak answer:* "Time travel keeps all history."

**5. Would you choose Delta or Iceberg?**
*Strong answer:* "By who writes. If Databricks is the main writer, Delta gets features first, and Iceberg reads cover other engines. If several engines need to write through a shared catalog, managed Iceberg is the better contract. Both are Parquet plus metadata, so the decision is about ecosystem more than performance."
*Follow-up:* "What does UniForm cost?" Metadata generation happens asynchronously on the writing compute and can raise driver usage.
*Weak answer:* "Iceberg is more open."

## Recap

- A Delta table is immutable files plus an ordered log.
- One atomic commit file gives atomicity; a fixed file list gives isolation.
- Deduplicate the merge source and compare sequence numbers.
- Deletion vectors save writes but leave data on disk.
- Time travel is for days, SCD2 is for years, and neither is a backup.

**Sources:** [Deletion vectors](https://learn.microsoft.com/en-us/azure/databricks/delta/deletion-vectors), [Isolation levels](https://learn.microsoft.com/en-us/azure/databricks/optimizations/isolation/isolation-levels), [Row-level concurrency](https://learn.microsoft.com/en-us/azure/databricks/optimizations/isolation/row-level-concurrency), [Change data feed](https://learn.microsoft.com/en-us/azure/databricks/delta/delta-change-data-feed), [VACUUM](https://learn.microsoft.com/en-us/azure/databricks/delta/vacuum), [Managed tables](https://learn.microsoft.com/en-us/azure/databricks/tables/managed), [Delta protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md)
