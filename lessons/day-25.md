# Day 25: Reliability, migration and production incidents

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 49–50, Python 49–50), 15 min speaking practice

## Outcomes

You can design disaster recovery with explicit targets, plan a migration from Hive metastore, Synapse, Hadoop or Data Factory in waves, and lead a production incident calmly.

## Why it matters

Most large Azure Databricks projects in India's service companies and global capability centres are migrations. Incident questions, on the other hand, are how interviewers find out whether you have really operated anything.

## Lesson

### Failures at different levels

| Failure | Protection |
|---|---|
| A task fails | Retries, idempotent writes |
| Wrong data written | Time travel, `RESTORE`, rerun from bronze |
| Table dropped | `UNDROP` within the retention period |
| Data files damaged or deleted in storage | Soft delete and backup in ADLS, copies |
| Availability zone fails | Zone-redundant services and storage |
| **Region fails** | Disaster recovery to a second region |
| Account or identity compromise | Least privilege, separate backup, audit |

Two important sentences for interviews: **"Replication is not backup"**, because a wrong `DELETE` is replicated in seconds. And **"Time travel is not backup"**, because it ends with `VACUUM` and lives in the same place.

### RPO and RTO

- **RPO** (recovery point objective): how much data you may lose, in time.
- **RTO** (recovery time objective): how long until service is restored.

They are business decisions with a price. Ask per product: "What does one hour without it cost?"

| Tier | Example | RPO / RTO | Approach |
|---|---|---|---|
| 1 | Order and payment feeds | 5 min / 1 h | Replicated continuously, tested quarterly |
| 2 | Finance reports | 24 h / 8 h | Daily replication, deployed by code |
| 3 | Exploration | None | Rebuild from code if needed |

### Disaster recovery options

**Managed disaster recovery** replicates Unity Catalog metadata, managed table data and chosen workspace assets to a secondary region, provides a stable URL and runs the failover. Access is **gated**: you apply through your account team. You create the secondary storage and network. The documentation recommends it as the default when you have access. Not everything is covered (for example, policies such as row filters and ABAC are in Private Preview), so read the list.

**Do it yourself, active-passive:**

1. Second workspace, metastore, network and storage from the same Terraform code.
2. Jobs and pipelines deployed to both regions by CI/CD. They are paused in the second.
3. Data replicated by scheduled incremental `DEEP CLONE`, or by reading the change feed. The documentation warns against relying on geo-redundant storage for managed tables.
4. Sources: is the Event Hubs namespace also replicated? Which offsets apply after failover?
5. A written and **practised** failover and failback. Failback is harder: data created in the secondary must return.

*SQL · Not executed here*

```sql
CREATE OR REPLACE TABLE kirana_dr.silver.orders DEEP CLONE kirana_prod.silver.orders;   -- incremental on repeat runs
```

Streaming tables and materialized views cannot be cloned. Recreate them from their sources, or replicate through ordinary tables.

**Streaming state** is the difficult part. Checkpoints hold offsets for a specific source. After failover, start with a new checkpoint from a timestamp slightly *before* the failure, and depend on idempotent merges to remove the overlap.

### Migration: the general method

1. **Discover.** List tables, jobs, users, dependencies and *usage*. In most estates, a large part is unused. Do not migrate it.
2. **Classify:** retire, move as is, adapt, or redesign.
3. **Foundation first:** network, identity, catalogs, CI/CD, cost tags.
4. **Pilot:** one complete pipeline, including its report. Not the simplest one.
5. **Waves** by business domain, not by technology. A finance wave moves the finance tables, jobs and reports together.
6. **Run in parallel** and reconcile automatically.
7. **Switch, freeze the old one read-only, then switch it off** on an agreed date. Projects that skip the last step pay for two platforms for years.

**Reconciliation** is what convinces the business:

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F

old = spark.table("orders").select("order_id", "customer_id", "status", "total_amount")
new = (old.where("order_id <> 1007")                                                   # simulate a missing row
          .withColumn("total_amount", F.when(F.col("order_id") == 1010, F.col("total_amount") + 1).otherwise(F.col("total_amount"))))

def reconcile(a, b, key):
    cols = [c for c in a.columns if c != key]
    j = a.alias("a").join(b.alias("b"), key, "full_outer")
    differs = F.lit(False)
    for c in cols:
        differs = differs | ~F.col(f"a.{c}").eqNullSafe(F.col(f"b.{c}"))
    kind = (F.when(F.col(f"b.{cols[0]}").isNull(), "missing in new")
             .when(F.col(f"a.{cols[0]}").isNull(), "extra in new")
             .when(differs, "different").otherwise("equal"))
    return j.withColumn("result", kind)

r = reconcile(old, new, "order_id")
r.groupBy("result").count().orderBy("result").show()
r.where("result <> 'equal'").select("order_id", "result", F.col("a.total_amount").alias("old"), F.col("b.total_amount").alias("new")).show()
```

**Output (from an actual run)**

```text
+--------------+-----+
|        result|count|
+--------------+-----+
|     different|    1|
|         equal|   28|
|missing in new|    1|
+--------------+-----+

+--------+--------------+-------+-------+
|order_id|        result|    old|    new|
+--------+--------------+-------+-------+
|    1007|missing in new| 890.00|   NULL|
|    1010|     different|1260.00|1261.00|
+--------+--------------+-------+-------+
```

For large tables, compare counts and sums by day first, then row hashes only for the days that differ. Expect **legitimate** differences: rounding, time zones, collation, and bugs in the old system. Decide with the owner whether to reproduce an old bug. Write the decision down.

### Hive metastore to Unity Catalog

| Object | Tool |
|---|---|
| Assessment of the whole workspace | **UCX** (Databricks Labs; no formal support) |
| External tables | `SYNC` or the upgrade wizard: registers them without copying |
| Managed Delta tables | `DEEP CLONE` into managed tables. History is not migrated |
| External tables to managed later | `ALTER TABLE ... SET MANAGED` |
| No time to migrate everything | **Hive metastore federation:** Unity Catalog governs the old tables in place |
| Mounts | External locations and volumes |
| Code | Three-level names; a default catalog as an intermediate step |

*SQL · Not executed here*

```sql
SYNC SCHEMA kirana_prod.sales FROM hive_metastore.sales DRY RUN;       -- shows what would happen
ALTER TABLE kirana_prod.sales.orders SET MANAGED;                      -- external Delta to managed
```

Common blockers: `DBFS` paths in code, RDD code and init scripts, instance-level credentials, jobs with "no isolation" clusters, and workspace-local groups. Since 8 October 2026, new workspaces have no DBFS root, no mounts and no Hive metastore, so old automation fails there.

### Synapse, Hadoop and Data Factory

| Source concept | Databricks target | Watch out for |
|---|---|---|
| Synapse dedicated pool, distribution keys | Delta with liquid clustering | T-SQL procedures: SQL scripting, transactions, temporary tables |
| Synapse Spark | Lakeflow Jobs | Libraries, `mssparkutils` calls |
| Hive on Hadoop | Delta and Spark SQL | SerDes, UDFs in Java, small files, implicit type casts under ANSI mode |
| Oozie or Airflow | Lakeflow Jobs, or keep Airflow | Do not change everything at once |
| Data Factory pipelines | Keep as orchestrator, or Lakeflow Connect and Jobs | Self-hosted integration runtime for on-premises sources |
| Data Factory mapping data flows | Lakeflow pipelines | Rewrite; do not copy the structure one to one |

**Genie Migrate** assesses a source system and converts SQL and ETL code with an AI agent. Some parts are in Beta. It speeds up the conversion. It does not remove the need for reconciliation.

**Data Factory or Lakeflow Jobs?** If a company has 500 working Data Factory pipelines, then calling Databricks jobs from them is fine. For new work inside Databricks, Lakeflow Jobs give better repair, lineage and system tables. Decide per wave.

### Leading an incident

```text
 1. Acknowledge   "I have it." One leader, one channel.
 2. Assess        Who is affected? Since when? Is it getting worse?
 3. Contain       Stop the damage: pause the job, revoke access, mark the dashboard.
 4. Communicate   What we know, what we do, when the next update comes.
 5. Restore       The quickest safe way back. Not the elegant fix.
 6. Verify        Check with data, not with a green icon.
 7. Learn         Blameless review: cause, detection, action with owner and date.
```

The most common mistake is to start with step 5, and to search for the root cause while the wrong numbers are still visible to customers.

## Learn by example: four incidents

**Incident 1: "The revenue job fails with `OutOfMemoryError` since today."**
What changed? Code and configuration: nothing. Input: 40 times more rows for one `store_id`, because a test system sent events to production. Contain: filter and quarantine that store, then rerun. Prevent: a volume check per store, and authentication for producers. *Lesson:* when the code did not change, the data did.

**Incident 2: "The stream runs, but silver is six hours behind."**
Check input rate against processing rate: 9,000 rows per second in, 5,000 processed. Batch time grows because state grows, because someone removed the watermark last week. Contain: more compute buys time. Restore: add the watermark back. This changes the state, so start with a new checkpoint from a timestamp, and let the idempotent merge remove duplicates. Prevent: alert on lag, and test for a watermark in review.

**Incident 3: "Yesterday's gold is doubled."**
The job timed out in the orchestrator, was started again, and both runs appended. Contain: mark the dashboard. Restore: `RESTORE TABLE` to the version before the second append, if nothing else has been written since, or rerun the day with `replaceWhere`. Prevent: an idempotent write and `max_concurrent_runs: 1`.

**Incident 4: "All jobs fail since 02:00 with 403 from storage."**
All jobs at the same moment means shared infrastructure, not code. The audit and activity logs show that a storage firewall rule was changed by the infrastructure pipeline. Restore: revert the rule. Prevent: a smoke test that reads one file from every location after each infrastructure change. *Lesson:* the scope of the failure tells you where to look.

## Lab

1. Practise recovery: delete rows, find the version in `DESCRIBE HISTORY`, and `RESTORE`. Drop a managed table, and `UNDROP` it.
2. `DEEP CLONE` a table twice, with a small change in between. Compare `num_copied_files` in the two results.
3. Run the reconciliation function on two versions of one of your tables.
4. Write a one-page runbook for "gold is late" in your capstone: symptoms, checks, actions, contacts.
5. **Check:** read the runbook aloud as if you were tired at 3 a.m. Is every step a command or a link?

## Decision table

| Situation | Choose |
|---|---|
| Wrong write an hour ago, nothing after it | `RESTORE` |
| Wrong write, with good writes after it | Repair the affected rows or partitions by rerun |
| Region protection, access to managed DR | Managed DR |
| Hive tables, two years of migration time | Federation first, migrate in waves |
| Old report that nobody can explain | Ask who uses it. Then retire it |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| DR test fails: jobs cannot read data | Grants, secrets or endpoints missing in the second region | Everything as code; test regularly |
| Migration 90% complete for a year | No date for switching off | Agree the date in the plan |
| Totals differ by 0.01% | Rounding or type changes | Agree a tolerance; use `DECIMAL` |
| Same incident every month | Review without owned actions | Track actions like features |

## Check yourself

**1. (Recall) What is RPO?** The maximum accepted data loss, measured in time.

**2. (Recall) Which command registers external Hive tables in Unity Catalog without a copy?** `SYNC`.

**3. (Recall) Can you clone a streaming table?** No.

**4. (Applied) Why is geo-redundant storage not a DR plan?** It also copies errors, does not include the control plane, and may copy table files in an inconsistent order.

**5. (Applied) All pipelines in one workspace fail at once. First hypothesis?** Shared infrastructure: network, identity, storage or a policy change.

**6. (Applied) How do you restart a stream in the second region?** New checkpoint, start slightly before the failure, idempotent writes.

**7. (Scenario) Management wants "no data loss, no downtime" for all 2,000 tables.** Show tiers with cost for each. Usually 30 tables need tier 1.

**8. (Scenario) The old system calculates tax wrongly. What does the migration do?** Reproduce first, so that reconciliation can prove the migration. Then correct it as a separate, approved change with a date.

## Interview questions

**1. Plan a migration of a 500 TB Synapse and Hadoop estate.**
*Strong answer:* "Inventory with usage, then retire what is unused. Foundation as code. A pilot that includes a hard pipeline. Then waves by domain, each with parallel run, automated reconciliation and a switch-off date. Tools convert most of the SQL, and people review the rest. I report progress as 'reports moved and old jobs stopped', not as 'tables copied'."
*Follow-up:* "What is the biggest risk?" Unknown consumers and undocumented logic. So I use access logs and announce early.
*Weak answer:* "Copy the data first, then convert the code."

**2. Describe a disaster recovery design.**
*Strong answer:* "I begin with RPO and RTO per tier. Infrastructure and jobs exist in both regions as code, and are paused in the second. Tier 1 data is replicated continuously by managed DR or incremental clones. Streams restart from timestamps with idempotent sinks. We test twice a year, including the way back."
*Follow-up:* "Who decides to fail over?" A named business owner, with criteria that were written before the event.
*Weak answer:* "ADLS is geo-redundant."

**3. Tell me about a production incident.** (Use your own. Structure below.)
*Strong answer:* "Impact in one sentence, how it was detected, what I did to contain it, how I found the cause, how I verified, what we changed so that it cannot happen again, and what I would do differently."
*Follow-up:* "How long until customers knew?" Have an honest answer.
*Weak answer:* A story in which another team was guilty.

**4. Hive metastore to Unity Catalog with 5,000 tables and no downtime?**
*Strong answer:* "Assessment with UCX. Federation gives governance on day one. External tables through `SYNC`, managed ones through deep clone. Change the code to three-level names with a default catalog, so the switch is a configuration. Migrate in waves by dependency, with writers before readers. Remove the old access last."
*Follow-up:* "How do you handle writes during a clone?" Repeat the incremental clone, then a short pause for the final one, and switch the writer.
*Weak answer:* "Run UCX."

**5. A dashboard is wrong, and the CEO presents in 30 minutes.**
*Strong answer:* "First tell the CEO's office that the number is wrong, and give the last verified number with its date. Then contain, and find the quickest correct figure, perhaps with a direct query from silver. The complete repair comes after the meeting. Trust is lost by silence, not by a known error."
*Follow-up:* "And if you are not sure?" Say so, with what is known and when you will know more.
*Weak answer:* "I would try to fix the pipeline quickly."

## Recap

- Replication is not backup, and neither is time travel.
- RPO and RTO are business decisions with a price.
- Migrate by domain, reconcile automatically, and switch the old system off.
- In an incident: contain and communicate before you look for the root cause.
- If everything fails at once, look at what is shared.

More practice: production incidents A1 to A10, data migrations C1 to C4 and code migrations D1 to D3 in Part 7.

**Sources:** [Disaster recovery](https://learn.microsoft.com/en-us/azure/databricks/admin/disaster-recovery), [Managed disaster recovery](https://learn.microsoft.com/en-us/azure/databricks/admin/managed-disaster-recovery), [Clone](https://learn.microsoft.com/en-us/azure/databricks/tables/operations/clone), [Upgrade Hive tables](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/migrate), [UC-only workspaces](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/upgrade/uc-only-migration), [Convert to managed](https://learn.microsoft.com/en-us/azure/databricks/tables/convert-to-managed), [Hive metastore federation](https://learn.microsoft.com/en-us/azure/databricks/query-federation/hms-federation-concepts), [Genie Migrate](https://learn.microsoft.com/en-us/azure/databricks/migration/genie-migrate/)
