# Day 9: Structured Streaming foundations

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 17–18, Python 17–18), 15 min speaking practice

## Outcomes

You can explain micro-batches, checkpoints, triggers and output modes, connect to Azure Event Hubs, and choose the cheapest latency that satisfies the requirement.

## Why it matters

"Real time" is the most expensive phrase in a requirements document. Senior engineers are expected to turn it into a number, then pick the simplest design that meets that number.

## Lesson

### The model

Structured Streaming treats a stream as a table that keeps growing. You write a normal DataFrame query, and the engine runs it incrementally. In the default mode it processes **micro-batches**:

```text
1. Ask the source: which offsets are new?
2. Write the planned offsets to the checkpoint   (offsets/42)
3. Run the query on exactly that range
4. Write results to the sink
5. Mark the batch complete                       (commits/42)
```

If the job dies between steps 2 and 5, the restart reads `offsets/42`, sees no `commits/42`, and **replays the same range**. This is the core of fault tolerance.

### Exactly-once needs three parts

| Part | Requirement |
|---|---|
| Source | Replayable: can return the same offsets again (Kafka, Event Hubs, Delta, files) |
| Engine | Checkpointed offsets and state |
| Sink | Idempotent or transactional (Delta records the query ID and batch ID) |

If any part is missing, the end-to-end guarantee is **at-least-once**. Sending an SMS from a stream cannot be exactly-once, because the SMS gateway cannot take part in the transaction. Design for that with a deduplication key.

### The checkpoint

```text
checkpoint/
  metadata      query ID
  offsets/      planned range per batch
  commits/      completed batches
  sources/      source state (for example, the Auto Loader file log)
  state/        aggregation, join and deduplication state
```

Rules:

- One checkpoint per query. Never share or copy one.
- Store it in a volume or external location with restricted access.
- Some changes to a query are allowed with an old checkpoint, such as adding a filter or a column in a stateless query. Others are not: changing grouping keys, the number of stateful operators, or the source.
- Deleting the checkpoint means starting again. With an append sink, that duplicates data.

### Triggers

| Trigger | Behaviour | Typical use |
|---|---|---|
| Unspecified | Next micro-batch starts when the previous one ends | Lowest micro-batch latency; constant storage calls |
| `processingTime="1 minute"` | Fixed interval | Near real time with controlled cost |
| `availableNow=True` | Processes everything available in rate-limited batches, then stops | **Incremental batch; the most cost-effective option** |
| `realTime="5 minutes"` | Long-running batch, records processed as they arrive | Sub-second operational workloads |
| `once=True` | One batch | Deprecated; use `availableNow` |
| `continuous` | Spark experimental mode | Not supported on Databricks |

`availableNow` is the most underused feature in streaming. You get checkpoints, exactly-once behaviour and automatic incremental progress, and you pay for compute only while it runs. Running it hourly covers most "we need streaming" requests.

**Real-time mode** schedules all stages at the same time and passes data between them as it is produced. Documentation cites latency as low as five milliseconds. It needs enough task slots for all stages at once, so it uses more compute. In `realTime="5 minutes"`, five minutes is the checkpoint interval, not the latency.

### Output modes

| Mode | Emits | Use with |
|---|---|---|
| Append | Only final rows | Stateless queries; windowed aggregations with a watermark |
| Update | Rows changed in this batch | Aggregations upserted to a table |
| Complete | The full result each time | Small aggregates only; state is never dropped |

### Controlling batch size

The first batch after a long outage may contain millions of records and run out of memory. Limit it: `maxFilesPerTrigger` or `maxBytesPerTrigger` for files and Delta, and `maxOffsetsPerTrigger` for Kafka.

If a batch has already been planned, the limit does not shrink it on restart, because the range is fixed in the checkpoint. Scale up once to get through it.

### Azure Event Hubs

Event Hubs is Azure's managed event log. Its **Kafka-compatible endpoint** on port 9093 lets you use Spark's built-in Kafka source.

| Event Hubs | Kafka |
|---|---|
| Namespace | Cluster |
| Event hub | Topic |
| Partition | Partition |
| Consumer group | Consumer group |

*Python · Not executed here*

```python
EH_NAMESPACE, EH_NAME = "kirana-events", "app-events"
conn = dbutils.secrets.get("streaming", "eh-listen-connection")      # listen-only policy, never root
jaas = ('kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="$ConnectionString" password="{conn}";')

events = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", f"{EH_NAMESPACE}.servicebus.windows.net:9093")
    .option("subscribe", EH_NAME)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas)
    .option("startingOffsets", "earliest")          # used only when there is no checkpoint
    .option("maxOffsetsPerTrigger", 500_000)
    .load())

bronze = events.selectExpr("CAST(key AS STRING) AS event_key", "CAST(value AS STRING) AS payload",
                           "topic", "partition", "offset", "timestamp AS enqueued_ts",
                           "current_timestamp() AS _ingested_at")
```

Prefer Unity Catalog **service credentials** with a managed identity over connection strings where your runtime supports it, because there is no secret to rotate.

Facts worth knowing:

- **Ordering is guaranteed only within a partition.** Use `customer_id` or `order_id` as the key when order matters.
- Spark normally creates one task per Kafka partition, so partition count limits read parallelism. `minPartitions` can split further.
- Spark tracks offsets in its checkpoint. It does not commit them to the consumer group, so consumer lag tools that read group offsets show nothing useful. Read lag from the query progress instead.
- If retention expires while the job is down, data is lost. `failOnDataLoss=true` (the default) makes this visible. Do not disable it to "fix" an error.

### foreachBatch

`foreachBatch` gives you each micro-batch as a normal DataFrame, so you can `MERGE` or write to several targets. It provides **at-least-once** execution, so your code must be idempotent.

*Python · Not executed here*

```python
from delta.tables import DeltaTable

def upsert(batch_df, batch_id: int):
    latest = batch_df.selectExpr("*", "row_number() OVER (PARTITION BY order_id ORDER BY seq DESC) AS rn").where("rn = 1").drop("rn")
    (DeltaTable.forName(batch_df.sparkSession, "kirana_dev.silver.orders").alias("t")
        .merge(latest.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll(condition="s.seq > t.seq")
        .whenNotMatchedInsertAll()
        .execute())

(orders_stream.writeStream.foreachBatch(upsert)
    .option("checkpointLocation", "/Volumes/kirana_dev/silver/_meta/orders")
    .trigger(availableNow=True).start())
```

For plain appends to several tables, set `txnAppId` and `txnVersion=batch_id` on each write, and Delta skips a batch that it has already committed.

### Streaming from a Delta table

A Delta table can be a source. Two behaviours matter:

- By default, a stream expects **appends only**. An `UPDATE` or `DELETE` on the source makes it fail.
- `skipChangeCommits=true` ignores commits that change existing rows. Reading the **change feed** (`readChangeFeed=true`) processes them properly.

### Monitoring

*Python · Not executed here*

```python
q = stream.writeStream.queryName("orders_bronze").toTable("...")
q.lastProgress     # inputRowsPerSecond, processedRowsPerSecond, durationMs, stateOperators
```

| Signal | Meaning |
|---|---|
| `processedRowsPerSecond` below `inputRowsPerSecond` for a long time | Falling behind |
| Batch duration longer than the trigger interval | Needs more compute or less work |
| State rows growing without limit | Missing watermark (Day 10) |
| `numInputRows` = 0 when you expect data | Source or permission problem |

### Production rules

The documentation recommends pipelines in continuous mode on serverless for new continuous workloads. If you run your own streams: use jobs compute, not all-purpose; use the Continuous job trigger so that failures restart; do not enable autoscaling for Structured Streaming on classic compute; and remove `display` and `count` calls.

## Learn by example

**Problem.** Operations asks for a "real-time" dashboard of orders per store.

**Naive solution.** An always-on cluster with the default trigger.

**What goes wrong.** You ask how the dashboard is used. Store managers look at it every 15 minutes. An always-on cluster works for 24 hours to serve data that is needed 96 times a day.

**Improved solution.** Compare options by latency *and* compute hours:

*Python · Tested*

```python
def compute_hours_per_day(mode, minutes_per_run=0.0, every_min=None):
    return 24.0 if mode == "always_on" else round(24 * 60 / every_min * minutes_per_run / 60, 1)

options = [("always on, 5 s latency", compute_hours_per_day("always_on")),
           ("availableNow every 15 min", compute_hours_per_day("batch", 2.0, 15)),
           ("availableNow every 60 min", compute_hours_per_day("batch", 4.0, 60))]
for name, h in options:
    print(f"{name:28s} {h:5.1f} compute-hours/day  ({h / 24:.0%} of always-on)")
```

**Output (from an actual run)**

```text
always on, 5 s latency        24.0 compute-hours/day  (100% of always-on)
availableNow every 15 min      3.2 compute-hours/day  (13% of always-on)
availableNow every 60 min      1.6 compute-hours/day  (7% of always-on)
```

The same code serves all three. Only the trigger and the schedule change. That gives you a useful answer in the meeting: "Fifteen minutes costs about an eighth of five seconds. If a real use case needs seconds, we change one line."

## Lab

1. Stream from your bronze Delta table to a silver table with `availableNow`.
2. Run it twice. Read the `offsets` and `commits` folders with `dbutils.fs.head`.
3. Simulate a failure: raise an exception inside `foreachBatch` after the merge. Restart, and confirm that no duplicates appear.
4. Delete one row from the source table and rerun the stream. Read the error. Fix it once with `skipChangeCommits`, then once with the change feed.
5. **Check:** you can say which batch IDs were replayed.
6. **Optional, Azure:** create a Basic Event Hubs namespace, send 100 events and read them. The Kafka endpoint needs the Standard tier or higher. Delete the namespace the same day.

## Decision table

| Latency needed | Choose |
|---|---|
| Hours | Scheduled batch, or `availableNow` |
| 5 to 60 minutes | `availableNow` on a schedule or file arrival trigger |
| Seconds to a minute | Continuous pipeline, or `processingTime` |
| Under one second | Real-time mode |
| Request and response, single record | Not Spark: use an application with Lakebase or model serving |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Duplicates after redeployment | New checkpoint path with an append sink | Keep the path stable; use an idempotent sink |
| Out of memory on the first batch after an outage | No rate limit | `maxOffsetsPerTrigger`; scale up once |
| Stream fails with an update or delete detected on the source | Source table is not append-only | Change feed or `skipChangeCommits` |
| High storage bill, little data | Default trigger polls constantly | Set `processingTime` or `availableNow` |
| `startingOffsets` change has no effect | A checkpoint exists, so it is ignored | New checkpoint with a planned backfill |

## Check yourself

**1. (Recall) What are the three requirements for exactly-once?** A replayable source, checkpointed offsets and state, and an idempotent or transactional sink.

**2. (Recall) Which trigger replaces `once`?** `availableNow`.

**3. (Recall) What guarantee does `foreachBatch` give?** At-least-once.

**4. (Applied) Event Hubs has 8 partitions and your cluster has 64 cores. What happens?** About 8 tasks read. Most cores wait. Increase partitions or set `minPartitions`.

**5. (Applied) You need ordering per order. What do you use as the message key?** `order_id`, so that all its events go to one partition.

**6. (Applied) Which output mode suits an hourly aggregate that is written with `MERGE`?** Update.

**7. (Scenario) A stream has run for a year. You must change its aggregation from hourly to 15 minutes. How do you deploy?** The state is incompatible. Start a new query with a new checkpoint and target, backfill from bronze, compare, then switch consumers.

**8. (Scenario) The business says that "events are missing". Where do you look?** Source retention and `failOnDataLoss`, rows dropped by a late-data rule, parse failures, and rows filtered in silver. Trace one missing event by key through each layer.

## Interview questions

**1. How does Structured Streaming recover from failure?**
*Strong answer:* "Before each batch it writes the planned offset range to the checkpoint, and after the batch it writes a commit marker. On restart, a batch with offsets but no commit is replayed with the same range. State is restored from the same version. If the sink is Delta, the query ID and batch ID in the transaction log make the replay harmless."
*Follow-up:* "The sink is a REST API." Then it is at-least-once. I send an idempotency key made from the query ID, batch ID and record key.
*Weak answer:* "It uses checkpoints."

**2. Batch or streaming for a new pipeline?**
*Strong answer:* "I write it as streaming code and run it as batch. `availableNow` gives incremental processing without writing my own high-water-mark logic, and we can lower latency later by changing the trigger. I use plain batch for full recomputations or for sources that cannot be read incrementally."
*Follow-up:* "What is a disadvantage?" The checkpoint is extra state to manage, and logic changes to stateful queries need a migration.
*Weak answer:* "Streaming if data comes from Kafka."

**3. Your stream is falling behind. What do you do?**
*Strong answer:* "First I read the progress metrics to find where the time goes: reading, processing, state or commit. If it is reading, I check partitions. If processing, I look for skew, UDFs or expensive merges. If state, I check the watermark and the RocksDB state store. I scale only when tasks are even and cores are busy."
*Follow-up:* "The merge is slow." Cluster the target by the merge key, enable deletion vectors, prune with a date condition, and use fewer, larger batches.
*Weak answer:* "Add more workers."

**4. How is real-time mode different from micro-batch?**
*Strong answer:* "Micro-batch plans a range and runs stages one after another, so latency is at least one batch. Real-time mode keeps a long batch open, schedules all stages together and streams records between them. It reaches milliseconds, but needs slots for all stages at once, and longer checkpoint intervals mean longer replays."
*Follow-up:* "Would you use it for ETL?" No. ETL does not benefit from milliseconds, and micro-batch is cheaper with simpler recovery.
*Weak answer:* "It is faster streaming."

**5. Event Hubs, Kafka or Zerobus?**
*Strong answer:* "If several consumers need the events, or replay is needed outside the lakehouse, I need a message bus: Event Hubs on Azure for low operations, Kafka if we need its ecosystem or portability. If the only destination is a Delta table, Zerobus writes directly and removes a system to run."
*Follow-up:* "What do you lose without a bus?" Buffering that is independent of the lakehouse, and fan-out to other consumers.
*Weak answer:* "Event Hubs, because we are on Azure."

## Recap

- Offsets are written before the batch and commits after it. Recovery is a replay.
- Exactly-once needs source, engine and sink together.
- `availableNow` gives streaming semantics at batch cost.
- Turn "real time" into a number, then price it.
- `foreachBatch` is at-least-once, so make it idempotent.

**Sources:** [Triggers](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/triggers), [Production considerations](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/production), [Real-time mode](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/real-time), [Kafka source](https://learn.microsoft.com/en-us/azure/databricks/connect/streaming/kafka/), [Event Hubs](https://learn.microsoft.com/en-us/azure/databricks/ldp/event-hubs)
