# Day 26: System design method, batch and CDC

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 51–52, Python 51–52), 15 min speaking practice

## Outcomes

You can lead a 45-minute design interview with a clear structure, do sizing arithmetic aloud, and defend a batch design and a CDC design.

## Why it matters

The design round decides the level at which you are hired. Interviewers do not look for one correct diagram. They look at whether you ask before you draw, use numbers, name trade-offs without being asked, and think about failure and cost.

## Lesson

### The structure: 45 minutes

| Minutes | Step | Output |
|---|---|---|
| 0–7 | **Requirements** | Consumers, latency, volume, quality, retention, privacy, budget |
| 7–12 | **Sizing** | Rows per second, TB per day, peak factor, cost range |
| 12–20 | **High-level design** | Sources, ingestion, layers, serving, on one page |
| 20–35 | **Two deep dives** | The parts that are hard in this problem |
| 35–42 | **Failure, security, cost, operation** | What breaks, how you know, how you recover |
| 42–45 | **Summary and trade-offs** | What you would change with more time, or at 10× |

Say the plan at the beginning: "I'll spend a few minutes on requirements and numbers, then the overall design, and then go deep where it is difficult. Please stop me if you want something else." You now lead the interview.

### Requirements: the seven questions

1. **Who** uses the result, and what do they decide with it?
2. **How fresh** must it be? Ask "What happens if it is an hour late?"
3. **How much:** events per day, row size, peak against average, growth, history?
4. **How correct:** may numbers change later? Is a duplicate worse than a loss?
5. **How sensitive:** personal data, regions, regulators?
6. **What exists:** sources, tools, team skills?
7. **What does it cost** to be wrong or down?

If the interviewer says "you decide", state an assumption with a number, write it down and continue.

### Sizing arithmetic

Useful constants: a day has 86,400 seconds, so round to 100,000. One million events per day is about 12 per second. A billion per day is about 12,000 per second. One KB × one billion = 1 TB.

*Python · Tested*

```python
def size(events_per_day, bytes_per_event, peak_factor=5, columnar_ratio=0.2, retention_days=365):
    avg_eps = events_per_day / 86_400
    raw_gb = events_per_day * bytes_per_event / 1e9
    delta_gb = raw_gb * columnar_ratio                   # assumption: JSON to compressed Parquet
    return {"avg events/s": round(avg_eps), "peak events/s": round(avg_eps * peak_factor),
            "raw GB/day": round(raw_gb, 1), "delta GB/day": round(delta_gb, 1),
            "delta TB/year": round(delta_gb * retention_days / 1000, 1),
            "peak MB/s": round(avg_eps * peak_factor * bytes_per_event / 1e6, 1)}

for name, e, b in [("orders", 2_000_000, 1500), ("app events", 500_000_000, 800), ("rider GPS", 600_000_000, 150)]:
    print(name, size(e, b))
```

**Output (from an actual run)**

```text
orders {'avg events/s': 23, 'peak events/s': 116, 'raw GB/day': 3.0, 'delta GB/day': 0.6, 'delta TB/year': 0.2, 'peak MB/s': 0.2}
app events {'avg events/s': 5787, 'peak events/s': 28935, 'raw GB/day': 400.0, 'delta GB/day': 80.0, 'delta TB/year': 29.2, 'peak MB/s': 23.1}
rider GPS {'avg events/s': 6944, 'peak events/s': 34722, 'raw GB/day': 90.0, 'delta GB/day': 18.0, 'delta TB/year': 6.6, 'peak MB/s': 5.2}
```

State the ratio as an assumption: "JSON to Parquet is often five to ten times smaller; I'll use five." Then use the numbers to **decide**: 3 GB of orders a day does not need a large cluster, and 29 TB a year of app events is ordinary for Delta, but it does call for a decision about retention. If the calculation does not influence a decision, leave it out.

**Compute sizing** is a range, not a point: "A core processes perhaps 20 to 50 MB per second for simple transformations. 400 GB at 30 MB/s per core needs about 13,000 core-seconds, so 32 cores take about 7 minutes. I would measure it, then adjust." The rate is a rule of thumb. Say so.

### Trade-offs that you should be able to name

| Choice | Gain | Price |
|---|---|---|
| Streaming instead of batch | Freshness | Always-on cost, state, harder operation |
| One big table instead of many | Simplicity | Access control, blast radius |
| Pre-aggregate | Query speed | Staleness, less flexibility |
| Serverless | Start time, operation | Less control, network set-up |
| Managed connector | Time to market | Limits of the connector |
| Central team | Consistency | Becomes a bottleneck |

A sentence pattern that works: **"I choose X because of requirement Y. The price is Z, which I accept because… If W changed, I would choose differently."**

### Diagrams

Boxes left to right: sources, ingestion, bronze, silver, gold, serving. Write on each arrow *what* moves and *how often*. Add three horizontal bands: governance, orchestration, monitoring. Do not draw product logos. Do not add a component that you cannot explain.

## Learn by example

### Design A: batch sales platform for a supermarket chain

*"1,200 stores send daily sales files. Build the reporting platform."*

**Requirements.** Regional managers need yesterday's sales at 07:00. Finance needs correct monthly figures. Stores send files between 22:00 and 04:00; some are late or are sent again with corrections. 20 million receipt lines per day at peak season, 3 years of history.

**Sizing.** 20 million × 300 bytes = 6 GB raw a day, about 1.2 GB as Delta, 1.3 TB for 3 years. This is a *small* data problem with a *hard* reliability problem. Saying this aloud is worth more than any diagram.

```text
 Store files --> ADLS landing --Auto Loader (file events)--> bronze.sales_files
   (volume)      /store/date/                                 raw + file name + load time
                                                                   |
                                      expectations, quarantine     v
 dim_product, dim_store (SCD2) ------------------------->  silver.sales_lines   key: store, receipt, line
                                                                   |            replace per store + day
                                                                   v
                                        gold.daily_store_sales (materialized view) --> metric view --> BI
 control.expected_files (one row per store and day) --> completeness check --> 06:30 alert
```

**Deep dive 1: late and corrected files.** A correction replaces the whole day of a store. The natural unit of idempotency is therefore *store + business date*. The load uses `replaceWhere` (or a `REPLACE WHERE` flow) for these keys, so a corrected file simply wins. Keep the file version, and use the newest.

**Deep dive 2: completeness.** The question at 07:00 is not "did the job succeed?" but "are all 1,200 stores in?" A control table lists the expected files. At 06:30, a check compares them. The report shows "1,187 of 1,200 stores" instead of a silently wrong total.

**Failure.** Bad file: quarantine that file, continue with others. Missing store: alert operations with its name. Rerun: safe because of replacement by key.

**Cost.** One triggered serverless pipeline, perhaps 20 to 30 minutes a day, and a small warehouse with a short auto-stop. No streaming cluster.

**Trade-off.** Triggered processing at 02:00, 04:00 and 06:00 instead of continuous. Managers do not need sales during the night.

**At 10×.** 60 GB a day is still comfortable. The number of files becomes the bottleneck, so file events and larger files matter more than compute.

### Design B: CDC from 80 operational databases

*"80 SQL Server databases, one per country and product. Analysts want one current view and history, at most 15 minutes old."*

**Requirements.** 3,000 tables, of which 200 matter. 40 million changes per day in total. Deletes must be respected. Schemas are similar but not identical. The databases may not be slowed down.

**Sizing.** 40 million / 86,400 = 460 changes/s on average, perhaps 5,000/s in batch windows. At 500 bytes, 20 GB a day. Volume is easy. The *number of objects* is the problem: 200 tables × 80 databases = 16,000 flows if built naively.

```text
 80 SQL Servers --CDC/CT--> Lakeflow Connect gateways + ingestion pipelines --> bronze.<table>_changes
   (read replicas)          (grouped by region)                                  + source_db, sequence
                                                                                        |
                            metadata table: keys, sequence column, SCD type  ---------> v
                                                              AUTO CDC per table --> silver.<table>       (current)
                                                              one target for 80  --> silver.<table>_hist  (type 2)
                                                                                        |
                                                                                        v
                                                                               gold: conformed products
```

**Deep dive 1: one silver table from 80 sources.** Add `source_db` to the key, because `customer_id = 42` exists 80 times. Union the change feeds into one bronze table per entity, clustered by `source_db`. One pipeline then serves all countries, and a new country is a new source, not new code.

**Deep dive 2: ordering and schema differences.** The sequence is only comparable *inside* one database. With `source_db` in the key, comparisons happen per key, so this is correct. Differences between schemas: union by name, keep country-specific columns as `VARIANT`, and maintain a mapping table.

**Failure.** *Gateway down:* the source log keeps changes only for its retention period. Alert when the lag exceeds 25% of the retention. *Log lost:* new snapshot for the affected tables, with AUTO CDC removing the overlap. *DDL change:* the pipeline adds the new column, and a rename arrives as a new column plus a stopped one, so the mapping needs a review.

**Reconciliation.** Every day, compare the row counts and a checksum per table and database for closed periods. Without it, CDC drifts quietly.

**Security.** Data of some countries may not leave its region. Keep these in a regional catalog, and share only aggregates.

**Cost.** Gateways run continuously on classic compute, so group databases to use them well. Ingestion pipelines are triggered every 10 minutes.

**Trade-off.** Managed connectors cost more per row than self-built Debezium, but 80 databases with a small team make operation the main cost.

## Lab

1. Draw Design A from memory in 10 minutes. Compare.
2. Record yourself doing Design B in 20 minutes. Count how often you used a number.
3. Size a new case: 30 million smart meters that send a reading of 120 bytes every 15 minutes. Decide on ingestion and layout.
4. **Check, answer to 3:** 30M × 96 = 2.88 billion rows a day, 33,000/s on average, and synchronised peaks at each quarter of an hour. 346 GB raw a day. This needs a message bus, and clustering by meter and time. Ask whether anyone needs it faster than hourly.

## Decision table

| If the hard part is… | Go deep on… |
|---|---|
| Reliability | Idempotency, completeness checks, reruns |
| Many sources | Metadata-driven design, conforming |
| Low latency | State, checkpoints, serving layer |
| Volume | Layout, partition strategy, incremental processing |
| Sensitivity | Isolation, ABAC, erasure, audit |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Interviewer interrupts often | You draw before you ask | Seven questions first |
| "Why Kafka?" and no answer | Component added from habit | Every box needs a requirement |
| No time for failure handling | Too long on the diagram | Watch the clock; move at minute 20 |
| Design for Google's scale | No sizing | Calculate, then choose the simplest that fits |
| Silence during thinking | Fear of being wrong | "Let me compare two options aloud" |

## Check yourself

**1. (Recall) 5 billion events per day: average per second?** About 58,000.

**2. (Recall) What are the six steps?** Requirements, sizing, high level, deep dives, failure/security/cost, summary.

**3. (Recall) Which key do you use for corrected store files?** Store and business date.

**4. (Applied) 800 GB a day of JSON. Estimate one year in Delta.** At one fifth: 160 GB a day, about 58 TB a year.

**5. (Applied) The interviewer says "just assume it's big". What do you do?** Propose numbers, write them down and ask whether they fit.

**6. (Applied) Why include `source_db` in the CDC key?** Primary keys collide between databases, and sequences are only comparable within one.

**7. (Scenario) After 25 minutes the interviewer asks, "And now real time?"** Ask which consumer needs which latency. Change only that path, and explain the new cost.

**8. (Scenario) You realise at minute 30 that your key is wrong.** Say it: "I see a mistake: this key is not unique across countries. I'll add the source." Correcting yourself is a positive signal.

## Interview questions

**1. How do you begin a system design?**
*Strong answer:* "With consumers and the decision they make, then latency, volume, correctness and sensitivity. I turn that into two or three numbers. These tell me whether this is a volume, latency or reliability problem, and that shapes everything after."
*Follow-up:* "What if requirements conflict?" I name the conflict and offer two options with prices.
*Weak answer:* "I would use a medallion architecture."

**2. How do you size a cluster for a new pipeline?**
*Strong answer:* "Rough estimate from data volume and a per-core rate, then measure on 10% of the data and look at spill, skew and CPU. I size for the deadline with a reserve for reruns, for example finishing in half the available time."
*Follow-up:* "Why a reserve?" Because the day on which something fails is the day on which you need to run twice.
*Weak answer:* "I use autoscaling from 2 to 50."

**3. When is a data platform over-engineered?**
*Strong answer:* "When a component does not follow from a requirement. Streaming for daily reports, 14 layers, or five tools for 100 GB. The price is people's time for operation. I ask which box I could remove without breaking a requirement."
*Follow-up:* "Give an example from your work." Prepare one.
*Weak answer:* "It is better to be prepared for growth."

**4. How would your design change at 100× volume?**
*Strong answer:* "First I look at which assumption breaks: file listing, one hot key, full recomputation, the driver, or one warehouse. Usually layout and incremental processing carry the first 10×. After that I split by domain or tenant. The contracts between layers stay the same."
*Follow-up:* "What would you do today in preparation?" Only what is hard to change later: keys, clustering columns, retention and ownership.
*Weak answer:* "Larger clusters."

**5. Which single metric tells you that a platform is healthy?**
*Strong answer:* "The share of data products that met their freshness and quality target this week, as seen by consumers. It includes failures that jobs do not report."
*Follow-up:* "And for the team?" Time to recover, and how much of the week goes to incidents.
*Weak answer:* "Job success rate."

## Recap

- Ask, size, draw, go deep, break it, summarise.
- Numbers must lead to a decision.
- Name the price of every choice.
- Small data with hard reliability is the most common real problem.
- Say your mistakes aloud and correct them.

More practice: architecture decisions E1 to E8 in Part 7.

**Sources:** [Reliability best practices](https://learn.microsoft.com/en-us/azure/databricks/lakehouse-architecture/reliability/best-practices), [Lakeflow Connect CDC](https://learn.microsoft.com/en-us/azure/databricks/ingestion/lakeflow-connect/cdc-overview), [AUTO CDC](https://learn.microsoft.com/en-us/azure/databricks/ldp/cdc). Sizing rates and the 45-minute plan are the author's rules of thumb, not published figures.
