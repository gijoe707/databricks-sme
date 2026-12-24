# Day 10: Stateful streaming and exactly-once

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 19–20, Python 19–20), 15 min speaking practice

## Outcomes

You can explain event time, watermarks and state precisely, predict which rows are dropped, join two streams, deduplicate safely, and write a custom stateful processor.

## Why it matters

This is the hardest common interview topic, and the easiest place to show real experience. Most candidates define a watermark. Few can say what happens to a row that is 11 minutes late with a 10-minute watermark. The honest answer is "it depends", and you will be able to say on what.

## Lesson

### Event time and processing time

- **Event time:** when something happened, recorded in the data.
- **Processing time:** when Spark sees it.

A rider's phone loses signal in a basement at 10:02 and uploads at 10:20. Business questions ("orders between 10:00 and 10:15") need event time. Event time brings the question that drives everything else: **how long do we wait for late data?**

### State

An aggregation across batches must remember partial results. That memory is **state**, kept on executors and saved to the checkpoint. The operators that need state are windowed aggregations, `dropDuplicates`, stream-stream joins and custom processors.

Without a rule for forgetting, state grows until the job fails. The rule is the watermark.

### Watermarks

```text
watermark = (maximum event time seen so far) - (allowed delay)
```

`withWatermark("event_ts", "10 minutes")` makes two promises:

1. Rows **within** the delay are never dropped.
2. State older than the watermark can be removed, so rows later than the delay **may be** dropped.

Read the second one again. It is "may be", not "will be". The watermark is updated **between** micro-batches, so a very late row can still be counted if its window's state has not yet been removed.

This simulation follows Spark's rules for a 10-minute tumbling window with a 10-minute watermark:

*Python · Tested*

```python
from collections import defaultdict
WINDOW, DELAY = 10, 10
state, watermark, max_seen, emitted = defaultdict(int), float("-inf"), float("-inf"), []

def micro_batch(batch_id, event_minutes):
    """Minutes past 10:00. The watermark in force was computed at the end of the previous batch."""
    global watermark, max_seen
    dropped = []
    for m in event_minutes:
        start = m // WINDOW * WINDOW
        if start + WINDOW <= watermark: dropped.append(m)          # the whole window is already closed
        else: state[start] += 1
        max_seen = max(max_seen, m)
    watermark = max(watermark, max_seen - DELAY)                   # advances after the batch
    for start in sorted(s for s in state if s + WINDOW <= watermark):
        emitted.append((start, state.pop(start)))                  # append mode: emit once, then forget
    print(f"batch {batch_id}: in={event_minutes} dropped={dropped} watermark=10:{watermark:02d} open={dict(state)}")

micro_batch(1, [2, 7, 12])
micro_batch(2, [21, 4])        # minute 4 is 17 minutes behind 21, but the watermark in force is only 10:02
micro_batch(3, [5, 25])        # minute 5 now belongs to a closed window
print("emitted windows (start minute, count):", emitted)
```

**Output (from an actual run)**

```text
batch 1: in=[2, 7, 12] dropped=[] watermark=10:02 open={0: 2, 10: 1}
batch 2: in=[21, 4] dropped=[] watermark=10:11 open={10: 1, 20: 1}
batch 3: in=[5, 25] dropped=[5] watermark=10:15 open={10: 1, 20: 2}
emitted windows (start minute, count): [(0, 3)]
```

In batch 2, the event from 10:04 was accepted although it was 17 minutes behind the newest event. In batch 3, the event from 10:05 was dropped, because its window had closed. Being able to explain that difference puts you ahead of most candidates.

### Choosing the delay

It is a business decision with a technical cost.

| Shorter delay | Longer delay |
|---|---|
| Less state, faster results in append mode | More state, later results |
| More late data lost | Less lost |

Measure it. Compute the distribution of `ingest_time - event_time` and pick, for example, the 99.9th percentile. Then **reconcile**: a nightly batch recomputes the last few days from bronze and corrects what the stream missed. That lets you keep a short watermark safely.

### Windows

| Type | Shape | Example |
|---|---|---|
| Tumbling | Fixed, no overlap | Orders per 10 minutes |
| Sliding | Fixed, overlapping | Last 30 minutes, updated every 5 |
| Session | Ends after a gap of inactivity | App session with a 30-minute gap |

*Python · Not executed here*

```python
from pyspark.sql import functions as F
per_store = (events
    .withWatermark("event_ts", "10 minutes")
    .groupBy(F.window("event_ts", "10 minutes"), "store_id")
    .agg(F.count("*").alias("orders")))
```

In **append** mode a window is written once, after the watermark passes its end. The first result therefore appears after about window length plus delay. In **update** mode results appear immediately and change later, so the sink must upsert.

**Idle sources.** The watermark advances only when new data arrives. If a source goes quiet, the last window stays open. When several streams are combined, Spark uses the **slowest** watermark by default, so one idle input delays all output.

### Deduplication

*Python · Not executed here*

```python
events.withWatermark("event_ts", "1 hour").dropDuplicatesWithinWatermark(["event_id"])
```

- `dropDuplicates(["event_id"])` without a watermark keeps every ID for ever.
- `dropDuplicates(["event_id", "event_ts"])` with a watermark works only if the duplicate has an **identical timestamp**.
- `dropDuplicatesWithinWatermark` deduplicates on the ID alone, provided that the copies arrive within the watermark delay. This is usually what you want.

For long horizons, deduplicate in the target with `MERGE` on the business key, because the target table is a cheaper memory than streaming state.

### Stream-static and stream-stream joins

**Stream-static:** each micro-batch joins with the version of the Delta table that is current when that batch starts. It is stateless. If a dimension row arrives after the fact, that fact stays unmatched, so plan a repair job.

**Stream-stream:** either side may arrive first, so both sides are buffered in state. To limit the state you need watermarks on both inputs **and** a time condition:

*Python · Not executed here*

```python
o = orders.withWatermark("order_ts", "15 minutes").alias("o")
p = payments.withWatermark("paid_ts", "30 minutes").alias("p")
joined = o.join(p, F.expr("""
    o.order_id = p.order_id AND
    p.paid_ts BETWEEN o.order_ts AND o.order_ts + INTERVAL 1 HOUR"""), "leftOuter")
```

An outer join emits the unmatched row only after the watermark proves that no match can arrive. "Orders with no payment after one hour" therefore appear after an hour plus the delay.

### The state store

State lives in a state store with versions per micro-batch. **RocksDB** keeps state in native memory and on local disk, so it handles millions of keys without JVM garbage collection pressure. It is the default in Runtime 17.3 LTS and above. On older versions, configure it yourself. **Changelog checkpointing** uploads only the changes, which shortens batch duration.

The number of state partitions is set by `spark.sql.shuffle.partitions` at the first run, and later changes of this setting are ignored. From Databricks Runtime 18 LTS, you can change it with `spark.sql.streaming.stateStore.partitions` and a restart (RocksDB only). On older runtimes, you need a new checkpoint, so choose it for the future size.

### Custom state: transformWithState

Use it when built-in operators cannot express the logic: timers, several state variables, or alerts on absence. It is available from Runtime 16.2 and replaces `mapGroupsWithState` and `flatMapGroupsWithState`.

*Python · Not executed here*

```python
from pyspark.sql.streaming import StatefulProcessor, StatefulProcessorHandle
from pyspark.sql import Row

class StuckOrderDetector(StatefulProcessor):
    """Alert when an order is not delivered within 45 minutes of being placed."""
    def init(self, handle: StatefulProcessorHandle) -> None:
        self.handle = handle
        self.placed = handle.getValueState("placed", "placed_ms long")

    def handleInputRows(self, key, rows, timerValues):
        for r in rows:
            if r.status == "PLACED":
                due = int(r.event_ts.timestamp() * 1000) + 45 * 60 * 1000
                self.placed.update((due,)); self.handle.registerTimer(due)
            elif self.placed.exists():                       # delivered or cancelled in time
                self.handle.deleteTimer(self.placed.get()[0]); self.placed.clear()
        return iter([])

    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
        self.placed.clear()
        yield Row(order_id=key[0], alert="NOT_DELIVERED_45_MIN")

    def close(self) -> None: ...

alerts = (order_events.withWatermark("event_ts", "5 minutes").groupBy("order_id")
    .transformWithState(statefulProcessor=StuckOrderDetector(),
                        outputStructType="order_id long, alert string",
                        outputMode="Append", timeMode="EventTime"))
```

The important idea is the **timer**. Ordinary streaming reacts to events. A timer lets you react to an event that did *not* happen.

State variables can have a time-to-live and support schema evolution, so you can extend a running application without losing its state.

### Exactly-once, end to end

| Pattern | Technique |
|---|---|
| Append to one Delta table | Built in |
| `MERGE` in `foreachBatch` | Unique key and sequence comparison |
| Append to several tables in `foreachBatch` | `txnAppId` and `txnVersion` |
| Write to a database | Upsert on a unique key |
| Call an external API | Idempotency key; the receiver must honour it |

## Learn by example

**Problem.** Alert when a KiranaKart store receives more than 50 orders in 10 minutes, so that riders can be moved.

**Naive solution.** `groupBy("store_id", window("order_ts", "10 minutes")).count()` in complete mode, with no watermark.

**What goes wrong.** State is never dropped. After six months there are 400 stores × 144 windows × 180 days, about 10 million windows, and all of them are rewritten each trigger. The job gets slower every week, then fails.

**Improved solution.** Three decisions, each with a reason:

1. **Update mode**, because operations needs an early signal. Append mode would report after the window closes plus the delay, when it is too late to help.
2. **A 5-minute watermark**, because a late order does not change today's staffing.
3. **Idempotent alerts** keyed by store and window, because update mode emits the same window several times.

*Python · Not executed here*

```python
surge = (orders.withWatermark("order_ts", "5 minutes")
    .groupBy("store_id", F.window("order_ts", "10 minutes", "5 minutes").alias("w"))
    .agg(F.count("*").alias("orders")).where("orders > 50"))

def upsert_alerts(df, batch_id):
    df.selectExpr("store_id", "w.start AS window_start", "orders").createOrReplaceTempView("s")
    df.sparkSession.sql("""
        MERGE INTO kirana_dev.gold.surge_alerts t USING s
        ON t.store_id = s.store_id AND t.window_start = s.window_start
        WHEN MATCHED THEN UPDATE SET orders = s.orders
        WHEN NOT MATCHED THEN INSERT (store_id, window_start, orders, first_seen)
             VALUES (s.store_id, s.window_start, s.orders, current_timestamp())""")

(surge.writeStream.outputMode("update").foreachBatch(upsert_alerts)
    .option("checkpointLocation", "/Volumes/kirana_dev/gold/_meta/surge").start())
```

State is now limited to about 400 stores × a few windows. A notification service reads new rows from `surge_alerts`, so an alert is sent once.

## Lab

1. Extend the simulation: add a second batch with `[31]` and predict the output before you run it.
2. On Databricks, use the `rate` source to create events, and shift 5% of them 20 minutes into the past. Aggregate with a 10-minute watermark.
3. Read `lastProgress["stateOperators"]`: note `numRowsTotal` and `numRowsDroppedByWatermark`.
4. Remove the watermark and watch the state grow over several batches.
5. **Check:** you can explain why the dropped count is lower than the number of late rows.

## Decision table

| Need | Choose |
|---|---|
| Counts per window, final only | Watermark and append mode |
| Early, changing results | Watermark, update mode, `MERGE` sink |
| Deduplicate retries within an hour | `dropDuplicatesWithinWatermark` |
| Deduplicate over months | `MERGE` on key |
| Match two streams | Stream-stream join with time bounds |
| "Something did not happen" | `transformWithState` with timers |
| Simple enrichment | Stream-static join |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Append mode shows no output for a long time | Waiting for the watermark | Expected; use update mode if early results are needed |
| State grows without limit | No watermark, or join without a time range | Add both |
| `withWatermark` has no effect | Applied after the aggregation, or on another column | Apply before, on the grouping time column |
| Last window never closes in tests | No later event arrives to advance the watermark | Send a later test event |
| Slow batches with high GC | Heap-based state store | RocksDB |
| Cannot change partitions after go-live | State is partitioned | New checkpoint and backfill |

## Check yourself

**1. (Recall) Write the watermark formula.** Maximum event time seen, minus the allowed delay.

**2. (Recall) What does a watermark guarantee?** Rows within the delay are processed. Rows later than that may be dropped.

**3. (Recall) What does a stream-stream join need to limit state?** Watermarks on both sides and a time-range condition.

**4. (Applied) Window of 10 minutes, delay of 10 minutes, append mode. When does the 10:00–10:10 window appear?** After the watermark reaches 10:10, which needs an event at or after 10:20, and at the end of that batch.

**5. (Applied) Why does `dropDuplicates(["id","ts"])` fail to remove a retry that has a new timestamp?** The two rows differ in `ts`, so they are not duplicates. Use `dropDuplicatesWithinWatermark(["id"])`.

**6. (Applied) One of two unioned topics goes silent. Output stops. Why?** The global watermark follows the slowest input. Investigate the quiet source, or change the multiple-watermark policy knowing that it can drop data.

**7. (Scenario) Finance sees streaming revenue 0.3% below the ledger. Explain and resolve.** Late rows were dropped by the watermark. Quantify with the dropped metric, reconcile nightly from bronze, and label the live number as provisional.

**8. (Scenario) You must detect riders who have sent no location for 5 minutes. Design it.** `transformWithState` keyed by rider. Each location resets a timer, and expiry emits an alert.

## Interview questions

**1. Explain watermarks to me.**
*Strong answer:* "A watermark is the engine's estimate of how complete event time is: the latest event time seen minus a delay I choose. It lets Spark close windows and drop state. Data inside the delay is guaranteed to be counted. Data beyond it may still be counted if the state exists, because the watermark moves only between batches. I pick the delay from the measured lateness distribution and reconcile the rest in batch."
*Follow-up:* "Does a watermark delay processing?" No. It affects when append mode emits and when state is dropped.
*Weak answer:* "It handles late data."

**2. How would you do exactly-once from Kafka to Delta, with an aggregation?**
*Strong answer:* "Kafka is replayable, the checkpoint holds offsets and state together per batch, and the Delta sink records query and batch ID. A failed batch is replayed from the same offsets and the previous state version. With `foreachBatch` I must make the write idempotent myself."
*Follow-up:* "Can Kafka itself contain duplicates?" Yes, from producer retries. Exactly-once processing does not remove duplicate *inputs*, so I still deduplicate on event ID.
*Weak answer:* "Spark guarantees exactly-once."

**3. Your stateful job's batch time grew from 10 seconds to 4 minutes over a month. Why?**
*Strong answer:* "I suspect state growth. I would plot state rows and memory from query progress. Causes: a missing watermark, a join without a time range, or a higher number of distinct keys. Then I would check whether the state store is RocksDB and whether snapshot uploads dominate. If state is stable, I would look at target table size and merge pruning."
*Follow-up:* "How do you fix it without losing data?" A new query with a new checkpoint, backfilled from bronze and run in parallel until the results match.
*Weak answer:* "Increase the cluster size."

**4. Stream-stream join or `MERGE` into a table?**
*Strong answer:* "A stream-stream join when matches arrive close in time and I need low latency. If one side can be days late, state would be huge, so I write both sides to a table and merge by key, treating the table as the state."
*Follow-up:* "What about late updates to the same order?" The table approach handles them with a sequence column. The join does not.
*Weak answer:* "Joins are always better."

**5. When do you need `transformWithState`?**
*Strong answer:* "When I need timers, several state variables per key, or custom expiry: fraud patterns, session logic with business rules, or alerts on missing events. For counts, deduplication and joins I use built-in operators, because they are optimised and easier to maintain."
*Follow-up:* "How do you test it?" Run it over a small static stream with a temporary checkpoint and assert the output, including timer expiry.
*Weak answer:* "For complex streaming."

## Recap

- Watermark = maximum event time minus delay, updated between batches.
- Inside the delay is guaranteed; outside it may be dropped.
- Bound every state: watermark, time-range join, or TTL.
- Append gives final results late; update gives early results that change.
- Reconcile streams with batch when money is involved.

**Sources:** [Watermarks](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/watermarks), [transformWithState](https://learn.microsoft.com/en-us/azure/databricks/stateful-applications/), [Streaming concepts](https://learn.microsoft.com/en-us/azure/databricks/structured-streaming/concepts), [Spark streaming guide](https://spark.apache.org/docs/latest/streaming/index.html)
