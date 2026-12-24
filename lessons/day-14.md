# Day 14: Checkpoint 2

**Time:** 6 hours. Review 90 min, mock 75 min, scoring 30 min, capstone milestone 2 120 min, drills 45 min (SQL 27–28, Python 27–28)

## 1. Review without notes (90 minutes)

1. Draw what happens between two micro-batches, including the checkpoint files (Day 9).
2. Work a watermark example by hand: 5-minute tumbling windows, 5-minute delay, batches `[1, 3]`, `[9]`, `[2, 12]`. Which rows are dropped, and which windows are emitted? The answer is below.
3. List five differences between a streaming table and a materialized view (Day 11).
4. Write SCD Type 2 from an empty page (Day 12).
5. List four idempotent write patterns (Day 13).
6. Explain how Auto Loader behaves when a new column appears (Day 8).

**Answer to 2.** After `[1, 3]` the maximum is 3, and the watermark is −2, so nothing closes. After `[9]` the maximum is 9, and the watermark is 4, so nothing closes, because the first window ends at 5. In `[2, 12]` the watermark in force is 4, so minute 2 is accepted (its window 0–5 is open). After the batch the maximum is 12, and the watermark is 7, so window 0–5 is emitted with 3 rows. Nothing was dropped.

## 2. Mock interview 2: pipelines and modelling (75 minutes)

### Section A: rapid questions (15 minutes)

| # | Question | Points a full answer must contain |
|---|---|---|
| 1 | What does `availableNow` do? | Processes all available data in batches, then stops; keeps checkpoints |
| 2 | How is `foreachBatch` made exactly-once? | Idempotent merge, or `txnAppId` and `txnVersion` |
| 3 | What is `_rescued_data`? | Data that did not fit the schema; must be monitored |
| 4 | When does a materialized view recompute fully? | Classic compute, unsupported operations, large changes |
| 5 | Why keep tombstones? | Late events after deletes |
| 6 | What is a semi-additive measure? | Stock; not summable over time |
| 7 | What are run-if conditions for? | Clean-up and failure branches |
| 8 | How do you quarantine? | Split by rule, handle NULL, keep the reason |
| 9 | Why not use a schedule for dependencies? | Late upstream; use data triggers |
| 10 | What runs continuously in Lakeflow Connect? | The gateway, on classic compute |

### Section B: live coding (20 minutes)

*"From `app_events`, build sessions with a 30-minute inactivity gap. Return session start, end, number of events, and whether it contained a purchase. The feed contains duplicate events."*

*SQL · Tested on local Spark*

```sql
WITH dedup AS (
  SELECT DISTINCT customer_id, event_ts, event_type, payload FROM app_events),
flagged AS (
  SELECT *, CASE WHEN event_ts - LAG(event_ts) OVER (PARTITION BY customer_id ORDER BY event_ts)
                      <= INTERVAL 30 MINUTES THEN 0 ELSE 1 END AS new_session
  FROM dedup),
numbered AS (
  SELECT *, SUM(new_session) OVER (PARTITION BY customer_id ORDER BY event_ts, event_type
                                   ROWS UNBOUNDED PRECEDING) AS session_no
  FROM flagged)
SELECT customer_id, session_no, MIN(event_ts) AS started, MAX(event_ts) AS ended,
       COUNT(*) AS events, bool_or(event_type = 'purchase') AS purchased
FROM numbered GROUP BY customer_id, session_no ORDER BY customer_id, session_no;
```

**Output (from an actual run)**

| customer_id | session_no | started | ended | events | purchased |
|---|---|---|---|---|---|
| 1 | 1 | 2026-11-10 08:00:00 | 2026-11-10 08:12:00 | 4 | True |
| 1 | 2 | 2026-11-10 19:00:00 | 2026-11-10 19:20:00 | 2 | False |
| 2 | 1 | 2026-11-10 09:00:00 | 2026-11-10 09:01:00 | 2 | False |
| 2 | 2 | 2026-11-10 09:45:00 | 2026-11-10 09:45:00 | 1 | False |
| 3 | 1 | 2026-11-10 10:00:00 | 2026-11-10 10:03:00 | 2 | False |
| 4 | 1 | 2026-11-10 21:00:00 | 2026-11-10 21:09:00 | 4 | True |
| 6 | 1 | 2026-11-10 23:50:00 | 2026-11-11 00:05:00 | 2 | False |

What the interviewer checks: the first event of each customer starts a session (NULL from `LAG` goes to `ELSE 1`); you asked what makes an event a duplicate, because `event_id` differs between the two copies; an explicit `ROWS` frame; and a session across midnight stays whole.

### Section C: design (25 minutes)

*"KiranaKart's payment provider offers a webhook and a daily settlement file. Design the pipeline that finance uses to reconcile."*

Points to reach:

1. **Clarify:** volume, how late the webhook can be, which source is authoritative, when finance closes the day.
2. **Ingest:** webhook events through an endpoint into Event Hubs or Zerobus, then bronze. Settlement files through Auto Loader.
3. **Silver:** current payment state by `payment_id` with `AUTO CDC`, sequenced by the provider's event time and ID.
4. **Reconcile:** a full outer join between silver payments and the settlement file by day. Classify: matched, amount differs, missing in ours, missing in theirs.
5. **Quality:** row counts and totals in the file trailer must match what was loaded.
6. **Operate:** late webhooks update old days, so gold is a materialized view. Alert on unmatched value, not only on count.
7. **Trade-offs:** why not only the daily file? Because operations need same-day status. Why not only the webhook? Because webhooks get lost.

### Section D: incident (15 minutes)

*"A streaming table was fully refreshed by mistake. Bronze now has 7 days of data instead of 2 years. Go."*

Strong walkthrough: stop the pipeline so that nothing else changes; check `DESCRIBE HISTORY` and whether an earlier version can be restored within the retention period (data files are normally kept for 7 days, so time matters); check that `VACUUM` has not run; rescue the older version into a separate table with `CREATE TABLE ... AS SELECT * FROM t VERSION AS OF n`; backfill the streaming table from it with a one-time flow; reconcile counts before consumers read it; then prevent a repeat with `pipelines.reset.allowed = false`, restricted permissions, and a scheduled copy of bronze. `CLONE` does not support streaming tables, so the copy must be a query. Whether the previous versions remain readable after a full refresh of a pipeline-managed table is UNVERIFIED here: test it in your environment before you need it.

## 3. Score yourself (30 minutes)

Use the table from Day 7. The target is 17 out of 25. Compare with Day 7 and write one sentence on what improved and one on what did not.

## 4. Capstone milestone 2 (120 minutes)

Complete **Milestone 2: silver, CDC and orchestration** in Part 2.

**Done when:** a job runs the pipeline end to end, a rerun changes nothing, quarantine contains your deliberate bad rows, and `silver.customers_scd2` has exactly one current row per active customer.
