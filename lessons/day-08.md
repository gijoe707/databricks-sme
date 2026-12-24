# Day 8: Ingestion: ADLS, Auto Loader, Azure Data Factory and VARIANT

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 15–16, Python 15–16), 15 min speaking practice

## Outcomes

You can choose an ingestion method, configure Auto Loader for production, handle schema drift without losing data, and store irregular JSON as `VARIANT`.

## Why it matters

Ingestion is where pipelines meet systems you do not control. Files arrive late, twice, half-written or with new columns. Interviewers use ingestion to see whether you design for failure or for the demo.

## Lesson

### The options

| Method | Source | Nature | Choose when |
|---|---|---|---|
| Lakeflow Connect managed connectors | SaaS, databases, file services | Managed, incremental | A connector exists for your source |
| Auto Loader (`cloudFiles`) | Files in object storage | Incremental streaming source | Files land continuously |
| `COPY INTO` | Files | Idempotent SQL batch | Simple loads with few files; the documentation recommends streaming tables for more scale |
| Streaming tables with `read_files` | Files | SQL over Auto Loader | SQL teams |
| Structured Streaming | Event Hubs, Kafka | Streaming | Event data |
| Zerobus Ingest | Your applications push rows | Direct write API | Events whose only destination is the lakehouse, without a message bus |
| Azure Data Factory (ADF) | 100+ systems | Copy and orchestrate | The organisation standardises on ADF, or needs its connectors or self-hosted runtime |
| Lakehouse Federation | External databases | Query in place | Ad hoc access, no copy (Day 18) |

### ADLS Gen2 essentials

ADLS Gen2 is Azure Blob Storage with a **hierarchical namespace**: real directories, atomic renames and POSIX-like permissions. Paths have the form `abfss://container@account.dfs.core.windows.net/path`.

Do not use the old ways to connect: `dbfs:/mnt` mounts, account keys in notebooks, or the deprecated `wasbs://` driver. Mounts give every user in the workspace the same access and bypass Unity Catalog. Use **external locations** for governed paths and **volumes** for files (Day 15).

### File formats

| Format | Layout | Schema in file | Good for |
|---|---|---|---|
| CSV | Row, text | No | Exchange with old systems; expect quoting and encoding issues |
| JSON | Row, text | Partly | APIs and events |
| Avro | Row, binary | Yes | Kafka messages, schema evolution |
| Parquet | Columnar, binary | Yes | Analytics |
| Delta, Iceberg | Parquet plus metadata | Yes | Tables |

A single gzip file cannot be split, so one task must read all of it. A 20 GB `.csv.gz` file uses one core no matter how large the cluster is. Ask the producer for many files of 100 MB to 1 GB.

### Auto Loader

Auto Loader is a Structured Streaming source that finds new files and processes each exactly once. It records files in a RocksDB key-value store inside the **checkpoint**, so it does not compare full directory listings with the target table.

*Python · Not executed here*

```python
raw = (spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/kirana_dev/bronze/_meta/orders/schema")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.schemaHints", "order_id BIGINT, total_amount DECIMAL(10,2)")
    .option("cloudFiles.useManagedFileEvents", "true")       # needs file events on the external location
    .load("/Volumes/kirana_dev/bronze/landing/orders/"))

(raw.selectExpr("*", "_metadata.file_path AS _source_file",
                "_metadata.file_modification_time AS _file_ts", "current_timestamp() AS _ingested_at")
    .writeStream
    .option("checkpointLocation", "/Volumes/kirana_dev/bronze/_meta/orders/checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable("kirana_dev.bronze.orders_raw"))
```

**How files are discovered:**

| Mode | How | Use |
|---|---|---|
| Directory listing | Lists the input path | Small or simple directories; no setup |
| File notification with **file events** | One managed queue per external location | **Recommended** at scale |
| Classic file notification | Event Grid and a queue per stream | Existing pipelines; more cloud permissions and quotas |

File events do not guarantee arrival order, so never assume that files are processed in sequence. Notification mode is not supported on Azure premium storage accounts, because they do not support queue storage.

**Schema inference.** Auto Loader samples the first 50 GB or 1,000 files. For JSON, CSV and XML it infers every column as **string** by default, to avoid type conflicts. Use `schemaHints` for the columns whose type you know.

**Schema evolution modes:**

| Mode | New column arrives |
|---|---|
| `addNewColumns` (default) | The stream **fails once** with `UnknownFieldException`, having recorded the new column. The restart succeeds |
| `addNewColumnsWithTypeWidening` | As above, and also widens types such as `int` to `long` |
| `rescue` | Never fails; new columns go to `_rescued_data` |
| `failOnNewColumns` | Fails until a person changes the schema |
| `none` | Ignores new columns |

The default surprises people: a failure is part of the design. Configure the job to **retry automatically**.

**`_rescued_data`** holds values that did not fit: unexpected columns, type mismatches or case differences. Monitor it. A pipeline that silently rescues 40% of `total_amount` values is broken, even though it is green.

**Cleaning up the source.** `cloudFiles.cleanSource` can move or delete processed files. Listing cost and storage cost both grow with old files.

### Streaming tables in SQL

*SQL · Not executed here*

```sql
CREATE OR REFRESH STREAMING TABLE kirana_dev.bronze.orders_raw
SCHEDULE EVERY 1 HOUR
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/kirana_dev/bronze/landing/orders/', format => 'json',
                       schemaHints => 'order_id BIGINT, total_amount DECIMAL(10,2)');
```

This uses Auto Loader and manages the checkpoint and schema location for you.

### VARIANT for irregular JSON

App events have a different shape per event type. Three choices exist:

| Approach | Problem |
|---|---|
| Keep JSON as `STRING` | Every query parses the text again |
| Declare a `STRUCT` | Breaks or drops data when the shape changes |
| `VARIANT` | Stores a binary encoding that is parsed once; no fixed schema needed |

*SQL · Tested on local Spark*

```sql
SELECT event_type,
       variant_get(v, '$.device.os', 'string')         AS os,
       try_variant_get(v, '$.items[0].product_id', 'int') AS first_product,
       variant_get(v, '$.query', 'string')             AS search_text
FROM (SELECT event_id, event_type, parse_json(payload) AS v FROM app_events)
WHERE event_id IN (1, 2, 3) ORDER BY event_id;
```

**Output (from an actual run)**

| event_type | os | first_product | search_text |
|---|---|---|---|
| app_open | android | NULL | NULL |
| search | android | NULL | milk |
| add_to_cart | android | 101 | NULL |

On Databricks, the shorter path syntax `v:device.os::string` does the same. Use `try_parse_json` when some input may be malformed, and keep the original text for those rows.

**Rule:** land events as `VARIANT` in bronze, and extract the fields you filter on into typed columns in silver. Typed columns can be clustered and used for data skipping.

### ADF and Databricks together

A common Azure pattern is that ADF copies from on-premises systems through a self-hosted integration runtime into ADLS, then triggers a Databricks job. Two rules keep it clean:

- Have ADF call a **Databricks job**, not individual notebooks, so that retries, compute and lineage stay in one place.
- Let ADF move data and Databricks transform it. Logic spread across both is hard to test and to debug.

If Lakeflow Connect supports the source, it removes the ADF step. Moving is not automatically right, because a working ADF estate has value.

### Bronze design rules

1. Append only; do not clean.
2. Add `_source_file`, `_ingested_at` and, for messages, offset and partition.
3. Keep the original record so that parsing bugs can be replayed.
4. Partition nothing; cluster by ingestion date if queries need it.
5. Set retention deliberately, because raw data often contains personal data.

## Learn by example

**Problem.** Stores upload JSON order files every minute. A new app version added `tip_amount`, and some old devices send `total_amount` as `"₹450"`.

**Naive solution.** `spark.read.json(path).write.mode("append")` every hour over the folder.

**What goes wrong.** Each run rereads everything, so rows are duplicated. If the read is filtered by modified time, late files are missed. When `tip_amount` appears, the append fails on a schema mismatch, and a data engineer is woken up. `"₹450"` becomes NULL and nobody notices.

**Improved solution.** Auto Loader handles discovery, evolution and rescue. Silver then parses safely and separates bad rows:

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
bronze = spark.createDataFrame([
    (1, "450.00", None), (2, "₹450", None), (3, "120.50", "10"), (4, "abc", None)],
    "order_id int, total_amount string, tip_amount string")
parsed = (bronze
    .withColumn("amount", F.expr("try_cast(regexp_replace(total_amount, '[^0-9.]', '') AS DECIMAL(10,2))"))
    .withColumn("tip", F.expr("try_cast(tip_amount AS DECIMAL(10,2))")))
good = parsed.where("amount IS NOT NULL")
quarantine = parsed.where("amount IS NULL").withColumn("reason", F.lit("unparseable total_amount"))
good.select("order_id", "amount", "tip").orderBy("order_id").show()
quarantine.select("order_id", "total_amount", "reason").show()
assert good.count() + quarantine.count() == bronze.count()      # nothing disappears
```

**Output (from an actual run)**

```text
+--------+------+-----+
|order_id|amount|  tip|
+--------+------+-----+
|       1|450.00| NULL|
|       2|450.00| NULL|
|       3|120.50|10.00|
+--------+------+-----+

+--------+------------+--------------------+
|order_id|total_amount|              reason|
+--------+------------+--------------------+
|       4|         abc|unparseable total...|
+--------+------------+--------------------+
```

The final assertion is the important line. Every input row is either accepted or quarantined with a reason.

## Lab

1. Write 3 small JSON files to the landing volume with `dbutils.fs.put`.
2. Run the Auto Loader stream with `availableNow`. Run it again and confirm that zero rows are added.
3. Add a file with a new column. Run: it fails. Run again: it succeeds. Look at the schema directory.
4. Add a file with a wrong type and inspect `_rescued_data`.
5. **Check:** bronze row count equals the total number of records across files, and each row has `_source_file`.
6. **Clean up:** keep the table for the capstone. Remove the test files.

## Decision table

| Situation | Choose |
|---|---|
| Millions of files per day in ADLS | Auto Loader with file events |
| One daily CSV, SQL team | Streaming table with `read_files`, or `COPY INTO` |
| Salesforce, Workday, SQL Server | Lakeflow Connect if supported, otherwise ADF |
| Application emits events, only the lakehouse needs them | Zerobus Ingest |
| Events that several systems consume | Event Hubs or Kafka |
| On-premises source with no inbound access | ADF self-hosted runtime, or Lakeflow Connect with ExpressRoute |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Stream reprocesses all files | Checkpoint deleted or path changed | Treat the checkpoint as production data |
| Two streams share a checkpoint and fail | One checkpoint per stream is required | Separate paths |
| Stream fails on every new column | No automatic retry | Job retries, or `rescue` mode |
| Partial files ingested | Producer writes in place | Write to a temporary name, then rename |
| Listing gets slower each month | Files never archived | File events, `cleanSource` |
| Overwritten files are not picked up | Auto Loader ignores changes to a processed path by default | Use unique names; `cloudFiles.allowOverwrites` only with a deduplicating target |

## Check yourself

**1. (Recall) Where does Auto Loader record processed files?** In a RocksDB store in the stream's checkpoint.

**2. (Recall) What is `_rescued_data`?** A column holding data that did not match the schema.

**3. (Recall) What is the default schema evolution mode, and what does it do on a new column?** `addNewColumns`. The stream fails once, records the column and succeeds on restart.

**4. (Applied) Why add `schemaHints`?** To set types for known columns, while others are inferred as strings.

**5. (Applied) A 15 GB gzip CSV takes 50 minutes on 20 workers. Why?** Gzip is not splittable, so one task reads it.

**6. (Applied) When is `VARIANT` better than `STRUCT`?** When shape varies between records or changes often. Use typed columns when the structure is stable and frequently filtered.

**7. (Scenario) Bronze has 1 million rows, the source says 1.02 million. How do you investigate?** Compare counts per file using `_source_file`, look for missing files, check corrupt or rescued records, and look at files that were overwritten after processing.

**8. (Scenario) The producer accidentally re-uploads yesterday's files with new names. What happens, and what protects you?** Auto Loader ingests them, because they are new paths. Bronze has duplicates; silver deduplicates on the business key and sequence.

## Interview questions

**1. Auto Loader or `COPY INTO`?**
*Strong answer:* "Both skip files already loaded. Auto Loader keeps state in a checkpoint, scales to billions of files, evolves schemas and supports file events. `COPY INTO` is a simple SQL command for modest volumes. For a new SQL pipeline I would use a streaming table over `read_files`, which is Auto Loader with managed state."
*Follow-up:* "How do you reload one file?" With `COPY INTO`, `FORCE`. With Auto Loader, copy it under a new name or run a separate batch backfill, then deduplicate downstream.
*Weak answer:* "Auto Loader is for streaming, COPY INTO for batch." Auto Loader with `availableNow` is batch.

**2. How do you handle schema drift?**
*Strong answer:* "I treat it by layer. Bronze accepts: add columns or rescue, and never lose data. Silver selects explicitly and casts with `try_cast`, sending failures to quarantine. Gold is a contract and changes only by review. I alert on the rescued rate and on new columns, because someone must decide what they mean."
*Follow-up:* "A column changed from integer to string." The value lands in rescued data. I decide whether to widen to string in silver, or parse, and backfill from bronze.
*Weak answer:* "I set `mergeSchema` to true everywhere."

**3. How does Auto Loader guarantee exactly-once?**
*Strong answer:* "It combines three things: discovered files recorded in the checkpoint, micro-batches planned before execution, and atomic Delta commits that carry the stream's ID and batch number. On a restart the same batch is replayed, and Delta ignores it if that batch was already committed."
*Follow-up:* "What breaks it?" Deleting the checkpoint, non-idempotent side effects in `foreachBatch`, or a producer sending the same data in new files.
*Weak answer:* "It checks which files are new."

**4. Design ingestion for 500 source tables.**
*Strong answer:* "I would make it metadata-driven: a control table with source, keys, mode, target and schedule, one tested ingestion module, and a `For each` task or generated pipeline that runs it per table. Large tables get their own compute. Adding a table becomes a reviewed configuration change."
*Follow-up:* "What is the danger of this pattern?" One bug affects 500 tables, and special cases turn the framework into its own programming language. I keep an exit for unusual sources.
*Weak answer:* "One notebook per table."

**5. When would you still use ADF?**
*Strong answer:* "When sources need its self-hosted runtime or a connector that we lack, or when it already orchestrates across non-Databricks systems. I keep transformations in Databricks, and ADF calls jobs."
*Follow-up:* "Who owns retries?" The Databricks job for task failures and ADF only for the trigger, so that both do not retry the same work.
*Weak answer:* "ADF is old, so I would replace it."

## Recap

- Use a managed connector if one exists, then Auto Loader, then custom code.
- The default evolution mode fails once by design, so enable retries.
- Watch `_rescued_data`: green pipelines can lose meaning.
- Bronze stores everything with lineage columns.
- `VARIANT` for changing JSON, typed columns for filters.

**Sources:** [Auto Loader](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/), [Schema evolution](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/schema), [File notification mode](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/file-notification-mode), [Production Auto Loader](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/production), [COPY INTO](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/copy-into/), [Zerobus Ingest](https://learn.microsoft.com/en-us/azure/databricks/ingestion/zerobus-overview), [Lakeflow Connect](https://learn.microsoft.com/en-us/azure/databricks/ingestion/lakeflow-connect/)
