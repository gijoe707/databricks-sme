# Day 2: Compute, runtimes, Photon, cost and developer tools

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 3–4, Python 3–4), 15 min speaking practice

## Outcomes

You can choose the right compute for a workload and defend the cost, explain access modes and Photon precisely, and work with Databricks from a terminal instead of only the browser.

## Why it matters

Compute choice is usually the largest cost lever on the platform and the most common root cause of "it works in my notebook but fails in the job". Interviewers use it to test whether you have paid attention to a bill.

## Lesson

### The compute family

| Compute | Runs | Lifetime | Use for |
|---|---|---|---|
| Serverless for notebooks, jobs, pipelines | Databricks account | On demand | Default for most new work |
| Jobs compute (classic) | Your subscription | Created for one run, then destroyed | Production batch that needs specific settings |
| All-purpose compute (classic) | Your subscription | Shared, long-running | Interactive development needing classic features |
| SQL warehouse | Serverless or your subscription | Auto-stop | SQL, BI, dashboards |
| Instance pool | Your subscription | Idle VMs held ready | Faster classic starts |

The rule to remember: **never run scheduled production jobs on all-purpose compute.** It has a higher DBU rate than jobs compute, and because it is shared, one user's library or memory problem can break a production run.

### Anatomy of a classic cluster

- **Driver:** one VM that runs your program, builds query plans and coordinates tasks. `collect()` and `toPandas()` bring data here, which is how drivers run out of memory.
- **Workers:** VMs that run executors, which process partitions in parallel. One core processes one task at a time.
- **Autoscaling:** you set minimum and maximum workers. It suits varying interactive or batch loads. It is less useful for steady streaming, where scale-down can be slow or disruptive to state.
- **Spot instances:** spare Azure capacity at a discount, which Azure can reclaim. Use spot for workers with fallback to on-demand. Keep the driver on-demand, because losing the driver kills the job.
- **Auto-termination:** stops an idle cluster. Set it on every all-purpose cluster.

### Choosing VM families

| Workload | Family | Reason |
|---|---|---|
| General ETL | General purpose (D series) | Balanced memory and CPU |
| Heavy joins, aggregations, skew | Memory optimised (E series) | Avoids spill to disk |
| Repeated reads of the same files | Families with local NVMe SSD | Disk cache |
| Heavy CPU parsing, few shuffles | Compute optimised (F series) | More CPU per rupee |
| Deep learning | GPU (NC, ND series) | Needs GPU runtime |

Start with fewer, larger workers for shuffle-heavy jobs, because more data stays within one machine and less crosses the network. Start with more, smaller workers for embarrassingly parallel work such as parsing files.

### Access modes

Access mode decides who can use a cluster and how code is isolated.

- **Standard** (formerly "Shared"): many users share the cluster. Lakeguard isolates user code from the engine, so Unity Catalog can enforce row filters and masks. It supports Python, SQL and Scala. This is the recommended default.
- **Dedicated** (formerly "Single user"): assigned to one user, or one group in Public Preview. Choose it for RDD APIs, GPUs, R, distributed ML or privileged machine access.

In the UI the default is **Auto**, which picks Standard unless you choose an ML runtime, a GPU or a runtime below 14.3.

### Databricks Runtime

The runtime is a versioned image containing Spark, Delta Lake, Photon and libraries. **LTS** versions receive long-term support, so production should use one.

| Runtime | Apache Spark | End of support |
|---|---|---|
| 18 LTS | 4.1.0 | 10 June 2029 |
| 17.3 LTS | 4.0.0 | 22 October 2028 |
| 16.4 LTS | 3.5.2 | 9 May 2028 |
| 15.4 LTS | 3.5.0 | 19 August 2027 |
| 14.3 LTS | 3.5.0 | 1 February 2027 |

Runtime 19 is the newest release listed (July 2026). Moving from Spark 3.5 to 4.x has one change that breaks jobs: **ANSI mode is on by default in Spark 4**. `CAST('abc' AS INT)` used to return NULL silently and now raises an error. Serverless also runs with ANSI mode on. Use `try_cast`, `try_divide` and `try_to_timestamp` where bad values are expected.

*SQL · Tested on local Spark*

```sql
SELECT try_cast('abc' AS INT) AS bad_number, try_divide(10, 0) AS safe_division, 10 / 4 AS division;
```

**Output (from an actual run)**

| bad_number | safe_division | division |
|---|---|---|
| NULL | NULL | 2.5 |

### Photon

Photon is a query engine written in C++. The standard Spark engine processes rows using generated Java code on the JVM. Photon processes data in **columnar batches** using CPU vector instructions, and manages memory outside the JVM, so there is no garbage collection for that work.

Photon speeds up scans, joins, aggregations, sorts and Delta writes. It does not speed up Python UDFs, RDD code or work dominated by network calls, because those do not run in Photon. If an operator is unsupported, the query falls back to standard Spark for that part and converts data between formats.

Photon has a higher DBU rate on classic compute. It pays off when the runtime falls by more than the rate rises. As arithmetic: if Photon doubles the DBU rate and VM cost equals the original DBU cost, a 60-minute job costing 2 units (1 DBU + 1 VM) becomes 3 units per hour. It must finish in under 40 minutes to be cheaper. Always check the multiplier for your VM and SKU on the pricing page.

It is always on for SQL warehouses.

### Serverless specifics that catch people out

From the current limitations page:

- Only Spark Connect APIs work, so there is no `sc` and no RDDs. Errors in column names surface when the query runs, not when the line is typed.
- There is no Spark UI. Use the query profile.
- Notebooks and jobs support only the `availableNow` streaming trigger (`once` is deprecated). An unset trigger raises `INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED`. Use a pipeline in continuous mode for always-on streams.
- PySpark UDFs run in sandboxes with a fixed default of 1 GiB of memory.
- Global temporary views and Maven coordinates are unsupported.
- The session time zone defaults to UTC.

Serverless jobs offer a **performance mode** choice: performance-optimised starts faster, while standard mode trades slower startup for lower cost. Standard mode suits scheduled jobs that are not urgent.

### SQL warehouse types

| Type | Photon | Predictive IO | Intelligent workload management | Startup | Location |
|---|---|---|---|---|---|
| Serverless | Yes | Yes | Yes | About 2–6 seconds | Databricks |
| Pro | Yes | Yes | No | Minutes | Your subscription |
| Classic | Yes | No | No | Minutes | Your subscription |
| Lakehouse Real-Time (Public Preview) | Specialised type for sub-second, high-concurrency reads | | | | Databricks |

Day 19 covers sizing.

### Cluster policies

A **compute policy** is a JSON document that fixes or limits cluster settings. It is the practical way to prevent cost accidents, because it blocks the configuration instead of reporting it afterwards.

*JSON · Not executed here*

```json
{
  "autotermination_minutes": {"type": "range", "minValue": 10, "maxValue": 30, "defaultValue": 15},
  "node_type_id":            {"type": "allowlist", "values": ["Standard_D4ds_v5", "Standard_E8ds_v5"]},
  "autoscale.max_workers":   {"type": "range", "maxValue": 8},
  "spark_version":           {"type": "regex", "pattern": "1[78]\\.[0-9]+\\.x-scala.*"},
  "custom_tags.cost_center": {"type": "fixed", "value": "growth-data"}
}
```

### Developer tools

| Tool | Purpose |
|---|---|
| Databricks CLI | Scripting, authentication, bundles |
| SDKs (Python, Go, Java) | Automation inside programs |
| REST API | Everything else is built on it |
| Databricks Connect | Run local IDE code against remote compute |
| VS Code extension | Edit, run and debug from an IDE |
| Git folders | Clone a repository inside the workspace |

*Python · Not executed here*

```python
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()                      # uses your CLI profile, or environment variables in CI

# Find all-purpose clusters with no auto-termination: a five-line cost audit
for c in w.clusters.list():
    if (c.autotermination_minutes or 0) == 0 and str(c.cluster_source) == "ClusterSource.UI":
        print(c.cluster_name, c.creator_user_name)
```

Authentication order of preference: **OAuth for people**, **OAuth or workload identity federation for service principals in CI**, and personal access tokens last. The documentation now labels tokens legacy, because they are long-lived secrets.

## Learn by example

**Problem.** A nightly KiranaKart job takes 50 minutes. It runs on an all-purpose cluster of one driver and 8 workers that stays on from 01:00 to 07:00 "so that it is ready".

**Naive solution.** Double the workers to finish faster.

**What goes wrong.** The job is finished within an hour, so the cluster is idle for 5 of 6 hours. Doubling the workers doubles the idle cost too.

**Improved solution.** Compare total cost before changing anything. The rates below are **illustrative units**, not published prices.

*Python · Tested*

```python
def classic_cost(hours, nodes, dbu_per_node_hour, dbu_rate, vm_rate):
    return round(hours * nodes * (dbu_per_node_hour * dbu_rate + vm_rate), 2)

all_purpose = classic_cost(hours=6.0,   nodes=9, dbu_per_node_hour=1.5, dbu_rate=0.55, vm_rate=0.40)
jobs        = classic_cost(hours=55/60, nodes=9, dbu_per_node_hour=1.5, dbu_rate=0.30, vm_rate=0.40)  # +5 min startup
print("all-purpose, always on:", all_purpose)
print("jobs compute, per run :", jobs)
print(f"saving per night      : {100 * (1 - jobs / all_purpose):.0f}%")
assert jobs < all_purpose
```

**Output (from an actual run)**

```text
all-purpose, always on: 66.15
jobs compute, per run : 7.01
saving per night      : 89%
```

Most of the saving comes from removing idle time, not from the lower rate. Moving to serverless removes the 5-minute startup as well. Tune the Spark code only after this, because no query optimisation beats switching off an idle cluster.

## Lab: audit and automate

1. Authenticate the CLI: `databricks auth login --host https://<workspace>`.
2. List compute and warehouses:

*Command line · Not executed here*

```bash
databricks clusters list
databricks warehouses list
databricks jobs list --limit 20
```

3. In a notebook, compare a built-in function with a Python UDF on 20 million rows. Time each and open the query profile:

*Python · Not executed here*

```python
from pyspark.sql import functions as F
df = spark.range(20_000_000).withColumn("s", F.concat(F.lit("ORD-"), F.col("id")))
df.select(F.length("s").alias("n")).agg(F.sum("n")).show()

@F.udf("int")
def py_len(s): return len(s)
df.select(py_len("s").alias("n")).agg(F.sum("n")).show()
```

4. **Check:** the UDF version is slower, and the profile shows a Python evaluation operator that Photon does not run.
5. **Clean up:** stop any classic cluster and set auto-stop on the warehouse to 5 or 10 minutes.

## Decision table

| Workload | Choose | Reason |
|---|---|---|
| Scheduled ETL, standard libraries | Serverless jobs, standard performance mode if not urgent | No idle cost |
| Scheduled ETL needing a private library image or init script | Classic jobs compute | Serverless does not support containers |
| BI with unpredictable concurrency | Serverless SQL warehouse | Fast scaling |
| Ten analysts exploring with Python | Standard access mode or serverless notebooks | Shared and governed |
| Distributed training on GPUs | Dedicated compute with ML runtime | Needs GPU and low-level access |
| Always-on stream, seconds of latency | Pipeline in continuous mode, or classic jobs compute | Trigger limits on serverless jobs |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| `sc is not defined` or RDD error after moving to serverless | Spark Connect only | Rewrite with DataFrame APIs |
| Job that ran for years now fails on a cast | ANSI mode after upgrading to Spark 4 | Use `try_cast`; quarantine bad rows |
| Dates shift by 5 hours 30 minutes | Session time zone is UTC, code assumed IST | Store UTC; convert at presentation with `from_utc_timestamp` |
| Job lost executors repeatedly | Spot VMs reclaimed | Fallback to on-demand; reduce spot share |
| Photon enabled but cost rose | Work is dominated by Python UDFs | Replace UDFs or disable Photon |

## Check yourself

**1. (Recall) What is a DBU?** A unit of processing capability per hour used for billing. The rate depends on workload type.

**2. (Recall) Which access mode is recommended for most workloads?** Standard.

**3. (Recall) Which work does Photon not accelerate?** Python UDFs, RDD operations and unsupported operators.

**4. (Applied) Why keep the driver on on-demand capacity?** Lost workers can be replaced and their tasks retried. A lost driver ends the application.

**5. (Applied) A serverless notebook stream fails with `INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED`. Fix it.** Add `.trigger(availableNow=True)`, or move the stream to a continuous pipeline.

**6. (Applied) Which runtime would you choose for a new production job, and why?** The newest LTS on which your libraries are tested, because it has the longest support and the current defaults.

**7. (Scenario) Finance reports that compute cost doubled, but job counts did not change. Where do you look first?** Idle all-purpose clusters without auto-termination, then autoscaling maximums, then a runtime or Photon change. Query `system.billing.usage` by SKU and tag.

**8. (Scenario) A team wants GPUs for a 10-minute nightly scoring job. What do you ask?** Whether the model really needs a GPU for inference, whether batch inference or model serving would be cheaper, and what the start-up time adds.

## Interview questions

**1. How do you choose between serverless and classic?**
*Strong answer:* "I start from serverless and look for a blocker: unsupported APIs, a network path that serverless cannot use, or a requirement for compute in our subscription. If nothing blocks it, I compare total cost over a week. Serverless wins for short, spiky or infrequent work, because classic pays for startup and idle. Classic can win for long, steady, fully used clusters with reserved VM pricing."
*Follow-up:* "Have you seen serverless cost more?" Yes: long-running, always-busy pipelines, or a badly written query that serverless scales up to serve.
*Weak answer:* "Serverless, because it is managed."

**2. What is Photon and when does it not help?**
*Strong answer:* "A vectorised C++ engine that processes columnar batches and avoids JVM garbage collection. It helps scans, joins, aggregates and Delta writes. It does not help Python UDFs or jobs waiting on I/O. On classic compute it raises the DBU rate, so I check that the runtime falls by more than the rate increases."
*Follow-up:* "How do you confirm it was used?" In the Spark UI SQL tab Photon operators are coloured differently, and in the query profile you can see the share of time in Photon.
*Weak answer:* "It makes queries faster."

**3. Explain standard and dedicated access modes.**
*Strong answer:* "Standard mode lets many users share compute, with Lakeguard isolating their code, so row filters and masks can be enforced. Dedicated mode is assigned to one user or group and allows low-level access such as RDDs and GPUs. I default to standard, and use dedicated for ML."
*Follow-up:* "Why does isolation matter for governance?" If user code shared the engine's process, it could read unmasked data from memory or steal the storage credential.
*Weak answer:* "Shared is for teams, single is for one person."

**4. How do you prevent runaway compute cost in a 200-person organisation?**
*Strong answer:* "Prevention first: compute policies that limit size, force auto-termination and require tags, and removal of unrestricted cluster creation. Then visibility: dashboards on system billing tables by team, with budgets and alerts. Then accountability: a monthly review of the ten most expensive jobs with their owners."
*Follow-up:* "Engineers say the policy blocks them." Offer a larger policy that needs approval and expires.
*Weak answer:* "I would send weekly cost emails."

**5. A job runs well in a notebook and fails in production. What differs?**
*Strong answer:* "Usually one of six things: identity, because the job runs as a service principal; runtime or library versions; relative paths; parameters and default catalog; data volume; and concurrency. I compare the run's compute specification and 'run as' identity with my session, then reproduce by running the job definition itself."
*Follow-up:* "How do you prevent it?" Deploy with bundles, pin dependencies, and run integration tests as the same service principal in a test workspace.
*Weak answer:* "I would check the logs", with nothing specific.

## Recap

- Default to serverless; justify exceptions with a specific blocker.
- Jobs compute for schedules, all-purpose only for development.
- Standard access mode is the default because governance depends on isolation.
- Spark 4 means ANSI mode: invalid casts fail instead of returning NULL.
- Idle time is usually the biggest saving. Enforce it with policies.

**Sources:** [Compute](https://learn.microsoft.com/en-us/azure/databricks/compute/), [Standard compute](https://learn.microsoft.com/en-us/azure/databricks/compute/standard-overview), [Dedicated compute](https://learn.microsoft.com/en-us/azure/databricks/compute/dedicated-overview), [Runtime releases](https://learn.microsoft.com/en-us/azure/databricks/release-notes/runtime/), [Photon](https://learn.microsoft.com/en-us/azure/databricks/compute/photon), [Warehouse types](https://learn.microsoft.com/en-us/azure/databricks/compute/sql-warehouse/warehouse-types), [Serverless limitations](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations)
