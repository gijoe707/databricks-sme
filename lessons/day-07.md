# Day 7: Checkpoint 1

**Time:** 6 hours. Review 90 min, mock 75 min, scoring 30 min, capstone milestone 1 120 min, drills 45 min (SQL 13–14, Python 13–14)

## 1. Review without notes (90 minutes)

Take a blank page for each prompt. Write or draw for 8 minutes, then compare with the lesson and mark gaps in red.

1. The architecture diagram, with the path of one query (Day 1).
2. A table of compute types with one reason to choose each (Day 2).
3. The journey from SQL text to tasks (Day 3).
4. Four join strategies, when each is chosen and how each fails (Day 3).
5. The contents of a Delta commit, and what happens when two writers collide (Day 5).
6. The diagnostic table from evidence to diagnosis (Day 6).

## 2. Mock interview 1: Spark, Delta and SQL (75 minutes)

Record yourself. Do not pause.

### Section A: rapid questions (15 minutes, 90 seconds each)

| # | Question | Points a full answer must contain |
|---|---|---|
| 1 | What is a stage? | Shuffle boundary; tasks per partition |
| 2 | Why is `NOT IN` risky? | NULL in subquery gives unknown; use `NOT EXISTS` |
| 3 | What is snapshot isolation? | Fixed file list at a version; immutable files |
| 4 | What does AQE need before it can act? | Run-time statistics from a completed shuffle |
| 5 | What is standard access mode? | Shared compute; Lakeguard isolation; governance |
| 6 | Why is `VACUUM` with zero retention dangerous? | Active readers and streams; lost time travel |
| 7 | When does Photon not help? | UDFs, RDDs, I/O-bound work |
| 8 | What is partial aggregation? | Map-side combine; less shuffle |
| 9 | Fan-out: what is it, and how do you detect it? | Non-unique join key; compare counts before and after |
| 10 | What are the billing components of classic compute? | DBUs plus VMs, disks and network |

### Section B: live SQL (20 minutes)

*Question: "For every store, give the busiest hour of the day by delivered orders. Show ties. Include stores with no delivered orders."*

Write your answer before reading on.

*SQL · Tested on local Spark*

```sql
WITH h AS (
  SELECT store_id, hour(order_ts) AS hr, COUNT(*) AS n
  FROM orders WHERE status = 'DELIVERED' GROUP BY ALL),
r AS (SELECT *, RANK() OVER (PARTITION BY store_id ORDER BY n DESC) AS rk FROM h)
SELECT s.store_id, s.city, r.hr AS busiest_hour, r.n AS orders
FROM stores s LEFT JOIN r ON r.store_id = s.store_id AND r.rk = 1
ORDER BY s.store_id, r.hr;
```

**Output (from an actual run)**

| store_id | city | busiest_hour | orders |
|---|---|---|---|
| 1 | Bengaluru | 8 | 6 |
| 2 | Mumbai | 19 | 2 |
| 3 | Delhi | 18 | 3 |
| 4 | Hyderabad | 21 | 2 |

What the interviewer checks: `RANK` rather than `ROW_NUMBER` because ties were requested; `LEFT JOIN` from `stores`; and `rk = 1` in the `ON` clause. In the `WHERE` clause it would turn the outer join into an inner join.

### Section C: debugging scenario (20 minutes)

*"A nightly job loads payments with `MERGE` and usually takes 12 minutes. Last night it took 3 hours and then failed with a concurrent modification error. Nothing was deployed. Talk me through it."*

A strong walkthrough:

1. **Separate the two problems.** Slowness created a longer window, which made a conflict more likely. The conflict may be a consequence.
2. **What changed, if not code?** Data volume, key distribution, target table growth, another job's schedule, or a runtime update.
3. **Evidence for slowness.** Compare last night's profile with a normal night: source rows, target files read, spill, maximum task time. A provider's full-month resend would show as 30 times the source rows.
4. **Evidence for the conflict.** `DESCRIBE HISTORY` shows which operation committed during the window, for example an hourly backfill or an `OPTIMIZE`.
5. **Recover now.** Is the load idempotent? If so, rerun it after the other writer has finished. Verify counts and sums for the day.
6. **Prevent.** Prune the target with a date condition, enable deletion vectors and row-level concurrency, stop the overlap in the schedule, and alert when duration exceeds twice the median.

### Section D: design warm-up (20 minutes)

*"Design the storage layout for `orders`: 5 million new orders per day, 3 years retained, queried by date and store for reports, and by `order_id` for support."*

Points to reach: about 5.5 billion rows, so at roughly 150 bytes compressed per row the table is about 800 GB; managed Delta; cluster by order date and store; support lookups by `order_id` need either a third key, search optimisation on managed tables, or a serving store such as Lakebase if they must return in milliseconds; correct handling of late updates through `MERGE` with a sequence; deletion after 3 years with auto-TTL or a scheduled delete.

## 3. Score yourself (30 minutes)

| Area | 1 | 3 | 5 |
|---|---|---|---|
| Correctness | Wrong or missing | Right with gaps | Right, with edge cases |
| Depth | Definition only | Explains mechanism | Mechanism, limits and trade-off |
| Structure | Rambles | Mostly ordered | States the plan, then follows it |
| Evidence | "It would be faster" | Names metrics | Uses numbers |
| Communication | Long silences | Clear | Checks understanding with the interviewer |

Below 15 out of 25: repeat Days 3 and 5 before Day 8. Write down three weakest topics now and give each 20 minutes on Day 8 or 9.

## 4. Capstone milestone 1 (120 minutes)

Open Part 2 and complete **Milestone 1: foundations and bronze**. You need catalogs and schemas created, the generator writing files to the landing volume, and a first bronze table with ingestion metadata.

**Done when:** you can delete the bronze table, rerun one notebook, and get the same row count.
