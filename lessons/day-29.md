# Day 29: Full mock interview loop

**Time:** 3 hours without a break longer than 10 minutes. Coding 40 min, technical depth 40 min, system design 45 min, leadership 30 min, scoring 25 min. Drills 57–58 are part of the coding round

## How to run it

Best with a colleague who reads the questions and interrupts you. If you are alone, record yourself with a camera and a timer. Speak in full sentences. Do not look anything up. The evaluation comes at the end, not between rounds.

> The four rounds are a sensible model of a senior loop. Companies differ. Ask the recruiter for the exact format.

## Round 1: coding (40 minutes)

### SQL (20 minutes)

*"Table `orders` with `order_id, customer_id, store_id, order_ts, status, total_amount`. For each store, return the longest period of consecutive calendar days with at least one delivered order: start, end and length. If there is a tie, return the latest."*

Stop here and write your solution before you read on.

*SQL · Tested on local Spark*

```sql
WITH days AS (SELECT DISTINCT store_id, to_date(order_ts) AS d FROM orders WHERE status = 'DELIVERED'),
runs AS (SELECT store_id, d, date_sub(d, CAST(ROW_NUMBER() OVER (PARTITION BY store_id ORDER BY d) AS INT)) AS grp FROM days),
agg AS (SELECT store_id, MIN(d) AS from_day, MAX(d) AS to_day, COUNT(*) AS days FROM runs GROUP BY store_id, grp)
SELECT store_id, from_day, to_day, days FROM agg
QUALIFY ROW_NUMBER() OVER (PARTITION BY store_id ORDER BY days DESC, to_day DESC) = 1
ORDER BY store_id;
```

**Output (from an actual run)**

| store_id | from_day | to_day | days |
|---|---|---|---|
| 1 | 2026-09-02 | 2026-09-05 | 4 |
| 2 | 2026-10-18 | 2026-10-19 | 2 |
| 3 | 2026-11-06 | 2026-11-06 | 1 |
| 4 | 2026-11-09 | 2026-11-09 | 1 |

| Points | Criterion |
|---|---|
| 1 | Asks about time zone, status and ties |
| 1 | Removes duplicates per day *before* numbering |
| 1 | Correct grouping of consecutive days |
| 1 | Handles the tie |
| 1 | Tests with an example, and mentions stores without orders |

### Python (20 minutes)

*"Write a class `RateLimiter(limit, window_seconds)` with a method `allow(key, now)` that returns whether a request is allowed in a sliding window. Then discuss memory and many servers."*

*Python · Tested*

```python
from collections import defaultdict, deque

class RateLimiter:
    def __init__(self, limit: int, window_seconds: float):
        if limit < 1 or window_seconds <= 0:
            raise ValueError("limit and window must be positive")
        self.limit, self.window = limit, window_seconds
        self._hits: dict[str, deque[float]] = defaultdict(deque)

    def allow(self, key: str, now: float) -> bool:
        q = self._hits[key]
        while q and q[0] <= now - self.window:      # drop requests that have left the window
            q.popleft()
        if len(q) >= self.limit:
            return False
        q.append(now)
        return True

rl = RateLimiter(limit=2, window_seconds=10)
print([rl.allow("u1", t) for t in (0, 1, 2, 10, 11, 11.5)], rl.allow("u2", 2))
```

**Output (from an actual run)**

```text
[True, True, False, True, True, False] True
```

| Points | Criterion |
|---|---|
| 1 | Clarifies sliding or fixed window, and behaviour at the limit |
| 1 | Correct with clean structure |
| 1 | Complexity: amortised O(1) per call, memory O(limit × keys) |
| 1 | Notices that inactive keys are never removed, and proposes a solution |
| 1 | Many servers: shared store, atomic operation, or approximate token bucket; thread safety |

## Round 2: technical depth (40 minutes)

One topic, asked deeper and deeper. Choose the one you are least confident about.

**Track A, Spark:**
1. A join of 2 TB with 40 GB takes three hours. What do you look at first?
2. The largest task has 80 times the median. Which kinds of skew are possible?
3. AQE is on. Why has it not helped?
4. You add salt. How do you choose the factor, and what does it cost?
5. How would the layout of the tables have avoided the shuffle?

*Reference points:* stages by duration, shuffle size, spill, skew; hot key, NULL key, or uneven files; AQE only splits partitions above thresholds, in supported join types, and not a single key in an aggregation; factor by ratio of the largest partition to the target, with the other side duplicated by the same factor; pre-aggregate, filter early, broadcast after a filter, cluster both by the key.

**Track B, streaming:**
1. A stream-stream join loses rows. How do you find out why?
2. What exactly does the watermark guarantee?
3. State is 400 GB. Is this a problem?
4. You must change the aggregation key. What about the checkpoint?
5. Prove that no event is processed twice.

*Reference points:* `numRowsDroppedByWatermark`, delay of both sources, time condition; it guarantees that data within the delay is *not* dropped, not that late data is dropped at once; RocksDB with changelog checkpointing, look at batch duration and commit time; new checkpoint, start from a timestamp, parallel run; idempotent sink with `txnVersion` or merge by key, plus reconciliation.

**Track C, governance:**
1. Someone sees data that they should not see. First five minutes?
2. How could it happen with ABAC active?
3. How do you find all copies of this data?
4. How do you prove deletion?
5. What would you change so that this cannot happen silently?

*Reference points:* contain first; missing tag, exempt group, direct storage access, copy made by a job; lineage plus exports and shares; delete, purge, vacuum after retention, history as evidence; classification scan, tag check in CI, test principals, alert.

| Points | Criterion |
|---|---|
| 1–5 | How many levels deep were you precise? One point for each |

## Round 3: system design (45 minutes)

*"A payment company processes 300 million transactions a day. Build a platform for (a) fraud detection in under one second, (b) settlement with merchants on the next day, (c) reports for the central bank, reproducible for eight years."*

Use the structure from Day 26. Afterwards, compare:

**Dominant requirement:** three consumers with contradictory needs: latency, correctness, and reproducibility.

**Sizing:** 300 million / 86,400 = 3,500/s, peak at a factor of 5 = 17,000/s. At 1 KB: 300 GB raw a day, about 60 GB as Delta, 175 TB in eight years.

**Design points:**

- Events to Event Hubs with the transaction ID. One immutable bronze table is the common truth.
- *Fraud:* real-time mode, features in an online store, model endpoint with a timeout and rule-based fallback. Decisions and features are logged.
- *Settlement:* silver with current state per transaction through AUTO CDC. Batch per business day with a cut-off. Reconcile with the ledger and with the bank file, and **block** the payout if totals differ.
- *Regulator:* reproducible means more than storing the data. Keep the inputs of each report as a dated snapshot, plus code version, parameters and result. Time travel is not suitable for eight years.
- Corrections are new entries, not updates.
- Card data is tokenised at entry. The platform never sees the number.
- Cost: only the fraud path is always on.
- Failure: what happens to payments if the fraud path is down? A business decision, defined in advance.

| Points | Criterion |
|---|---|
| 1 | Separates the three needs before drawing |
| 1 | Correct sizing that leads to a decision |
| 1 | Idempotency and reconciliation without being asked |
| 1 | Reproducibility through snapshot and version, not time travel |
| 1 | Failure behaviour, security and cost |

## Round 4: leadership (30 minutes)

Six minutes each, without notes:

1. Tell me about a project that did not go as planned.
2. Describe a disagreement with your manager.
3. How did you convince a team of something they did not want?
4. What would you do in your first 60 days here?
5. What questions do you have for us?

| Points | Criterion |
|---|---|
| 1 | Situation in under 30 seconds |
| 1 | Clear personal decisions with alternatives |
| 1 | Real numbers or observable results |
| 1 | Honest learning |
| 1 | Good questions to the interviewer |

**Reference for question 4:** "Days 1 to 30: understand. Talk to consumers and the team, run the pipelines, read the last ten incidents, deliver one small fix. Days 31 to 60: propose. A short list of risks and quick wins with costs, agree on one, deliver it with the team. I would not propose a new architecture in the first month."

## Scoring (25 minutes)

Coding counts 10 points (SQL 5, Python 5), the others 5 each. Total 25.

| Total | Meaning | Tomorrow |
|---|---|---|
| 21–25 | Ready | Light revision, start applying |
| 16–20 | Ready with a known gap | Use Day 30 for the weakest round |
| 10–15 | Knowledge is there, delivery is not | Repeat the mock in three days, aloud |
| Under 10 | Foundations have gaps | Two more weeks with Days 3, 5, 6, 10, 15 and 26 |

Write down for each round: one sentence that was strong, and one that you would delete.

## Recap

- Think aloud, ask first, test your own code.
- Depth is one topic five times, not five topics once.
- Say what you do not know, and how you would find out.
- Compare with your score from Day 7. The difference is your work of four weeks.

**Sources:** Original questions for this document, built on Days 3 to 28.
