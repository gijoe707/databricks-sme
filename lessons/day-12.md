# Day 12: Change data capture, slowly changing dimensions and Lakeflow Connect

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 23–24, Python 23–24), 15 min speaking practice

## Outcomes

You can design a CDC pipeline that survives late, duplicate and out-of-order events, build SCD Type 2 by hand and with `AUTO CDC`, and describe how Lakeflow Connect reads a production database.

## Why it matters

Almost every company copies operational databases into its lakehouse, so this is the most commonly built and most commonly broken pipeline. "Implement SCD Type 2" is a standard live exercise.

## Lesson

### What CDC is

**Change data capture** reads the changes made to a source (inserts, updates, deletes) instead of the whole table.

| Method | How | Captures deletes | Effect on source | Weakness |
|---|---|---|---|---|
| Full snapshot | Copy everything | By comparison | Heavy | Cost, misses intermediate changes |
| Query by `updated_at` | `WHERE updated_at > last` | **No** | Moderate | Misses deletes, and rows whose timestamp was not updated |
| Trigger-based | Database triggers write to a table | Yes | Slows each write | Fragile |
| **Log-based** | Reads the transaction log | Yes | Low | Needs log access and retention |

The `updated_at` method has a subtle hole. A transaction that starts at 10:00 and commits at 10:05 writes `updated_at = 10:00`. If you read at 10:03 and store 10:03 as your high-water mark, you never see that row. Subtract an overlap window and deduplicate, or use log-based capture.

### Order is everything

CDC events arrive with a **sequence**: a log sequence number, a commit timestamp or an increasing version. Kafka or Event Hubs may deliver them out of order across partitions, and files certainly do. So:

- Never use arrival time to decide which change is latest.
- Always compare with the sequence already stored in the target.
- If timestamps can tie, combine them: `STRUCT(commit_ts, log_position)`.

### SCD types

| Type | Behaviour | Example |
|---|---|---|
| 0 | Never changes | Original signup date |
| **1** | Overwrite; no history | Corrected spelling of a name |
| **2** | New row per version with validity dates | Customer's city, product price |
| 3 | Previous value in an extra column | Previous region after a reorganisation |
| 4 | Current table plus history table | Very fast-changing attributes |
| 6 | Combination of 1, 2 and 3 | Report by historical and current value |

Choose by asking: *will anybody need to know the old value as it was at the time?* If yes, use Type 2 for those columns only.

### SCD Type 2 by hand

`customer_changes` in the sample data contains the usual problems: an out-of-order event (sequence 9 is listed before 8), an update that changes nothing (sequence 6), and a delete.

*SQL · Tested on local Spark*

```sql
WITH ordered AS (
  SELECT *, LAG(city) OVER (PARTITION BY customer_id ORDER BY seq) AS prev_city,
            LAG(op)   OVER (PARTITION BY customer_id ORDER BY seq) AS prev_op
  FROM customer_changes),
real_changes AS (           -- drop updates that change no tracked column
  SELECT * FROM ordered
  WHERE op = 'DELETE' OR prev_op IS NULL OR prev_op = 'DELETE' OR NOT (city <=> prev_city)),
versions AS (
  SELECT customer_id, city, op, change_ts AS valid_from,
         LEAD(change_ts) OVER (PARTITION BY customer_id ORDER BY seq) AS valid_to
  FROM real_changes)
SELECT customer_id, city, valid_from, valid_to, valid_to IS NULL AS is_current
FROM versions
WHERE op <> 'DELETE'        -- a delete closes the previous version and creates no new one
ORDER BY customer_id, valid_from;
```

**Output (from an actual run)**

| customer_id | city | valid_from | valid_to | is_current |
|---|---|---|---|---|
| 1 | Bengaluru | 2026-06-03 09:00:00 | 2026-08-15 10:00:00 | False |
| 1 | Mysuru | 2026-08-15 10:00:00 | 2026-09-20 10:00:00 | False |
| 1 | Chennai | 2026-09-20 10:00:00 | 2026-10-05 10:00:00 | False |
| 1 | Bengaluru | 2026-10-05 10:00:00 | NULL | True |
| 2 | Mumbai | 2026-06-10 09:00:00 | 2026-08-01 10:00:00 | False |
| 2 | Pune | 2026-08-01 10:00:00 | NULL | True |
| 3 | Bengaluru | 2026-07-01 09:00:00 | 2026-09-01 10:00:00 | False |

Verify three things: customer 1's versions are in the right order although they arrived shuffled; customer 2 has two versions, not three; customer 3 has a closed version and no current row.

**Joining facts to an SCD2 dimension** uses a half-open interval, so that boundaries never match two versions:

*SQL · Not executed here*

```sql
SELECT o.order_id, c.city AS city_at_order_time
FROM silver.orders o
JOIN silver.customers_scd2 c
  ON o.customer_id = c.customer_id
 AND o.order_ts >= c.valid_from
 AND o.order_ts <  COALESCE(c.valid_to, TIMESTAMP '9999-12-31');
```

`BETWEEN` is wrong here, because it includes both ends.

### Incremental SCD2 with MERGE

One change needs **two** actions: close the old row and insert the new one. A `MERGE` applies at most one action per source row, so the source is doubled: once with the real key (to match and close) and once with a NULL key (never matches, so inserts).

*SQL · Not executed here*

```sql
MERGE INTO silver.customers_scd2 t
USING (
  SELECT s.customer_id AS merge_key, s.* FROM changes s
  UNION ALL
  SELECT NULL AS merge_key, s.* FROM changes s
  JOIN silver.customers_scd2 c ON s.customer_id = c.customer_id AND c.is_current
  WHERE NOT (s.city <=> c.city) AND s.op <> 'DELETE'
) s
ON t.customer_id = s.merge_key AND t.is_current
WHEN MATCHED AND (s.op = 'DELETE' OR NOT (t.city <=> s.city))
  THEN UPDATE SET valid_to = s.change_ts, is_current = false
WHEN NOT MATCHED AND s.op <> 'DELETE'
  THEN INSERT (customer_id, city, valid_from, valid_to, is_current)
       VALUES (s.customer_id, s.city, s.change_ts, NULL, true);
```

Its limits are important to state: `changes` must hold **one row per key**, and an event older than the current version corrupts the history. Handling several changes per batch and late events needs much more code. That is the argument for the next section.

### AUTO CDC

`AUTO CDC` (formerly `APPLY CHANGES`) does all of the above declaratively.

*SQL · Not executed here*

```sql
CREATE OR REFRESH STREAMING TABLE silver.customers_scd2;

CREATE FLOW customers_flow AS AUTO CDC INTO silver.customers_scd2
FROM STREAM(bronze.customer_changes)
KEYS (customer_id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY STRUCT(change_ts, seq)
COLUMNS * EXCEPT (op, seq)
STORED AS SCD TYPE 2
TRACK HISTORY ON (city);
```

*Python · Not executed here*

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import expr, struct

dp.create_streaming_table("silver.customers")
dp.create_auto_cdc_flow(
    target="silver.customers", source="bronze.customer_changes",
    keys=["customer_id"], sequence_by=struct("change_ts", "seq"),
    apply_as_deletes=expr("op = 'DELETE'"),
    except_column_list=["op", "seq"], stored_as_scd_type=1)
```

What you get:

- Correct handling of out-of-order events. Late history is inserted in the right place.
- For Type 2, validity columns named `__START_AT` and `__END_AT`. The current row has `__END_AT IS NULL`.
- `IGNORE NULL UPDATES` for sources that send only changed columns.
- `TRACK HISTORY ON` to create versions only for chosen columns.
- A new **bitemporal** storage option that keeps both business time and system time.

What it requires: serverless pipelines, or the Pro or Advanced edition. It is not part of open source Spark Declarative Pipelines.

**Only snapshots available?** `AUTO CDC FROM SNAPSHOT` compares consecutive snapshots and derives the changes. It cannot see changes that happened and were undone between two snapshots.

**Initial load plus changes.** Take the snapshot at a known log position, load it with a `once` flow, then apply changes from that position or slightly earlier. The sequence comparison makes the overlap harmless.

### Bitemporal, in one example

A customer moves on 1 August. You learn about it on 10 August. On 5 August a report said "Bengaluru".

- **Business time** says that the customer lived in Pune from 1 August.
- **System time** says that the platform believed Bengaluru until 10 August.

Type 2 alone answers one of those questions. Regulated reporting often needs both: "What was true?" and "What did we believe when we filed the report?"

### Lakeflow Connect database connectors

Managed CDC connectors exist for SQL Server, MySQL, PostgreSQL and Oracle, in various release states.

```text
Source database
   -> Ingestion gateway    (classic compute, runs CONTINUOUSLY, reads snapshot and change log)
   -> Staging volume       (Unity Catalog, purged after 30 days)
   -> Ingestion pipeline   (serverless, on your schedule)
   -> Streaming tables     (SCD type 1 or 2)
```

Points that distinguish someone who has read further than the marketing page:

- The gateway runs all the time, so that it captures changes before the source truncates its log. **You pay for that classic compute even when the pipeline is idle.**
- The gateway must reach the database over the network: ExpressRoute, VPN, peering or public endpoint.
- The initial snapshot can fail if the gateway is undersized.
- For SQL Server, Databricks recommends change tracking for every table with a primary key, because it puts less load on the source. CDC is for tables without a primary key; it records every operation and costs the source more. If both are enabled on a table, the connector uses change tracking ([source setup](https://learn.microsoft.com/en-us/azure/databricks/ingestion/lakeflow-connect/sql-server-source-setup)).
- **Query-based connectors** need no gateway and no CDC setup. They suit small tables and sources where you cannot enable log access.

### Propagating changes to gold

After silver holds current state, gold can be a materialized view that refreshes incrementally, or your own `MERGE` driven by the change feed. Remember that a change can move a row between groups: when an order's status goes from `DELIVERED` to `CANCELLED`, the old group must decrease. Materialized views do this for you. Hand-written incremental aggregates often forget it.

## Learn by example

**Problem.** KiranaKart copies `customers` from PostgreSQL. Support reports that customers who deleted their accounts are back in the marketing list.

**Naive solution.** Rerun yesterday's load.

**What goes wrong.** The pipeline does a hard delete on `DELETE`. A network retry later delivers an older `UPDATE` for the same customer. No row matches, so `WHEN NOT MATCHED THEN INSERT` creates the customer again. This is also a privacy incident.

**Improved solution.** Remember the sequence of the delete. The simulation shows both behaviours:

*Python · Tested*

```python
events = [(3, "INSERT", 1), (3, "UPDATE", 2), (3, "DELETE", 7), (3, "UPDATE", 5)]   # seq 5 arrives after 7

def naive(evts):
    table = {}
    for cid, op, seq in evts:
        if op == "DELETE": table.pop(cid, None)
        elif cid not in table or seq > table[cid]: table[cid] = seq
    return table

def with_tombstone(evts):
    table = {}                                      # cid -> (seq, is_deleted)
    for cid, op, seq in evts:
        if cid not in table or seq > table[cid][0]:
            table[cid] = (seq, op == "DELETE")
    return {c: s for c, (s, deleted) in table.items() if not deleted}

print("naive       :", naive(events), "<- customer 3 is back")
print("tombstone   :", with_tombstone(events))
```

**Output (from an actual run)**

```text
naive       : {3: 5} <- customer 3 is back
tombstone   : {}
```

In production, use `AUTO CDC`, which keeps tombstones internally, or add `is_deleted` and `seq` columns and expose a view that filters deleted rows.

## Lab

1. Load `customer_changes` into a bronze table and run the SCD2 query.
2. Build the pipeline with `AUTO CDC` Type 2. Compare results with your query using `EXCEPT` in both directions.
3. Insert a late event for customer 2 with sequence 3.5 (use a decimal or a struct). Confirm that history is corrected.
4. Join `orders` to the SCD2 table and compare revenue by *current* city with revenue by *city at order time*.
5. **Check:** no customer has two current rows: `GROUP BY customer_id HAVING COUNT_IF(__END_AT IS NULL) > 1` returns nothing.

## Decision table

| Source gives you | Use |
|---|---|
| Log-based change stream | `AUTO CDC` |
| Daily full extract | `AUTO CDC FROM SNAPSHOT` |
| Database that Lakeflow Connect supports | Managed connector |
| Table without `updated_at` or keys | Snapshot comparison with a hash of all columns |
| Only current value matters | SCD Type 1 |
| Value at time of event matters | SCD Type 2 |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Deleted records reappear | Late event after a hard delete | Tombstones or `AUTO CDC` |
| Fact rows double after a dimension join | Overlapping versions, or `BETWEEN` | Half-open intervals; test overlaps |
| Thousands of versions per key | A technical column such as `last_seen` is tracked | `TRACK HISTORY ON` chosen columns |
| Deletes never arrive | `updated_at` polling | Log-based CDC, or periodic key comparison |
| Gap in changes after an outage | Source log truncated | Longer log retention; new snapshot |

## Check yourself

**1. (Recall) Why does `updated_at` polling miss deletes?** A deleted row is not there to be selected.

**2. (Recall) Which columns does `AUTO CDC` add for Type 2?** `__START_AT` and `__END_AT`.

**3. (Recall) Which Lakeflow Connect component runs continuously on classic compute?** The ingestion gateway.

**4. (Applied) Why does manual SCD2 with `MERGE` union the source with a NULL key?** One change needs an update and an insert, and `MERGE` performs one action per source row.

**5. (Applied) Two updates have the same timestamp. How do you order them?** With a tie-breaker, in a struct: `STRUCT(commit_ts, log_position)`.

**6. (Applied) Which join condition is correct for validity ranges?** `ts >= valid_from AND ts < valid_to`, treating NULL as the far future.

**7. (Scenario) Source has 800 tables and no CDC. Where do you start?** Classify by size, change rate and need for deletes. Small tables: snapshot. Large and important tables: work with the database team to enable CDC. Do not design one solution for all 800.

**8. (Scenario) Source and target counts differ by 212 rows. Next step?** Compare keys in both directions, check in-flight changes at the comparison time, look at quarantine, then look at sequence gaps.

## Interview questions

**1. Implement SCD Type 2. Explain your choices.**
*Strong answer:* Start with questions: which columns need history, can events be late, and can a batch hold several changes per key? Then show the window-function version, mention no-op updates, deletes and half-open intervals, and say that in production you would use `AUTO CDC`, with the reason.
*Follow-up:* "A change arrives that belongs between two existing versions." Split the older version: shorten it and insert the late one. `AUTO CDC` does this; a simple `MERGE` does not.
*Weak answer:* A memorised `MERGE` that fails on two changes in one batch.

**2. How do you handle out-of-order events?**
*Strong answer:* "I order by a source sequence, never by arrival, and store that sequence in the target, so an older event cannot overwrite a newer one. For deletes I keep a tombstone with its sequence for longer than the maximum expected delay."
*Follow-up:* "What if the source has no sequence?" Use commit timestamp plus log position from the CDC tool. If there is nothing, state that correctness cannot be guaranteed and fall back to snapshots.
*Weak answer:* "I sort by timestamp."

**3. Load a 5 TB SQL Server table and keep it in sync.**
*Strong answer:* "First agree on impact and network path. Record the log position, take a parallel snapshot by key ranges from a replica if possible, then apply changes from the recorded position. The overlap is safe because merges compare sequences. Validate with counts and checksums per range before switching consumers."
*Follow-up:* "The snapshot takes three days, and the log is kept for two." Extend log retention, or snapshot in slices with a position per slice.
*Weak answer:* "Use JDBC with a daily overwrite."

**4. Lakeflow Connect or Debezium with Kafka?**
*Strong answer:* "Lakeflow Connect when the destination is the lakehouse and the source is supported, because there is no Kafka or Debezium to operate. Debezium with Kafka when other systems consume the same change events or the source is unsupported. I would compare the cost of the always-on gateway with that of running Kafka."
*Follow-up:* "How does the choice affect recovery?" Connect stages changes in a volume for 30 days. Kafka recovery depends on topic retention.
*Weak answer:* "Lakeflow Connect, because it is native."

**5. How do you validate a CDC pipeline?**
*Strong answer:* "Continuously: row counts and sums per slice at a common point in time, a hash comparison on a sample of keys, a rule that there is one current row per key, lag between source commit and target commit, and an alert on sequence gaps."
*Follow-up:* "Counts match, but the values are wrong." This is why I compare hashes of the columns, not only counts.
*Weak answer:* "I compare counts."

## Recap

- Sequence decides order, never arrival time.
- Keep tombstones, or deleted rows return.
- SCD2 joins use half-open intervals.
- `AUTO CDC` handles late, duplicate and deleted events; simple `MERGE` does not.
- The Lakeflow Connect gateway costs money while idle.

**Sources:** [AUTO CDC](https://learn.microsoft.com/en-us/azure/databricks/ldp/cdc), [SQL reference](https://learn.microsoft.com/en-us/azure/databricks/ldp/developer/ldp-sql-ref-apply-changes-into), [Bitemporal AUTO CDC](https://learn.microsoft.com/en-us/azure/databricks/ldp/cdc-bitemporal), [Managed database connectors](https://learn.microsoft.com/en-us/azure/databricks/ingestion/lakeflow-connect/cdc-overview)
