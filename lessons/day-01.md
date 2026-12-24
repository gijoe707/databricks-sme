# Day 1: The lakehouse and Azure Databricks architecture

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 1–2, Python 1–2), 15 min speaking practice

## Outcomes

By the end of today you can draw the Azure Databricks architecture from memory, explain where data and compute physically live, and justify a lakehouse over a separate data lake and warehouse.

## Why it matters

Architecture questions open most interviews because they separate people who used a notebook from people who ran a platform. In production, the control plane and compute plane split decides who is responsible for security, which network paths must be open, and which part of the bill comes from Azure rather than Databricks.

## Lesson

### From warehouse to lake to lakehouse

A **data warehouse** stores structured data in a proprietary format, tightly coupled to its own query engine. You get transactions, governance and fast SQL. You also get expensive storage, poor support for files, images and machine learning, and lock-in.

A **data lake** stores any file on cheap object storage such as Azure Data Lake Storage Gen2 (ADLS). You get low cost and openness. You lose transactions: if a job writing 200 files dies after 120, readers see 120 files. There is no safe update or delete, and no reliable schema.

Companies therefore ran both and copied data between them. That created two copies of the truth, two security models and a pipeline that existed only to move data.

A **lakehouse** adds a transactional metadata layer (Delta Lake or Apache Iceberg) on top of open Parquet files in the lake, and a governance layer (Unity Catalog) on top of that. The files stay in your storage account in an open format. The metadata layer supplies atomic commits, schema enforcement and time travel.

| Property | Warehouse | Lake | Lakehouse |
|---|---|---|---|
| Storage | Proprietary | Open files | Open files plus transaction log |
| ACID transactions | Yes | No | Yes |
| Unstructured data and ML | Weak | Strong | Strong |
| Governance | Strong, SQL objects only | File permissions | One catalog for tables, files, models, functions |
| Copies of data | Usually a second copy | One | One |

### The object hierarchy

```text
Databricks account (one per organisation, linked to a Microsoft Entra ID tenant)
 |-- Users, groups, service principals
 |-- Unity Catalog metastore (one per region)
 |     |-- catalog -> schema -> table / view / volume / function / model
 |-- Workspace: prod  --+
 |-- Workspace: dev   --+-- attached to the regional metastore
```

- The **account** is the top level. Identity, workspaces, metastores and billing are managed here.
- A **workspace** is where people work: notebooks, jobs, pipelines, clusters and warehouses. It is a real Azure resource in a resource group.
- A **metastore** is the regional container for governance metadata. Every workspace attached to it sees the same catalogs. Data is addressed as `catalog.schema.object`.

The important consequence is that data no longer belongs to a workspace. Two workspaces in the same region can query `prod.gold.daily_revenue` under identical permissions, with no copying.

### Control plane and compute plane

```text
 YOUR BROWSER / API / BI TOOL
        | HTTPS
        v
+--------------------------------------------+
| CONTROL PLANE (Databricks-managed)         |
| web app, job scheduler, Unity Catalog,     |
| cluster manager, notebook source           |
+--------------------------------------------+
   | relay tunnel, 443           | backbone
   v                             v
+--------------------------+  +---------------------------+
| CLASSIC COMPUTE PLANE    |  | SERVERLESS COMPUTE PLANE  |
| VMs in YOUR subscription |  | VMs in DATABRICKS account |
| and YOUR virtual network |  | same region as workspace  |
+--------------------------+  +---------------------------+
   |                             |
   v                             v
+--------------------------------------------+
| ADLS Gen2 in YOUR subscription             |
| Delta and Iceberg tables, files            |
+--------------------------------------------+
```

The **control plane** runs in Databricks' own Azure environment. It serves the UI, schedules jobs, stores notebook source and holds Unity Catalog metadata. It does not process your tables.

The **classic compute plane** runs in your subscription. When you start a classic cluster, Databricks creates virtual machines in your virtual network. You see them in Azure and pay Azure for them. The cluster opens an outbound connection on port 443 to a control plane relay, so no inbound ports are needed. This is called secure cluster connectivity, or "no public IP".

The **serverless compute plane** runs in Databricks' account, in your workspace's region. You do not see or manage VMs. Startup drops from minutes to seconds, and the price per unit already includes the machine. The trade-off is less control: no custom containers, no RDD API, no Spark UI, and different networking (Day 17).

**Storage** is separate from both. Turning off all compute does not affect your data, and any number of engines can read it at the same time.

### What happens when you run one query

1. Your browser sends the SQL to the control plane, which authenticates you with Entra ID.
2. The control plane sends it to compute (a warehouse or cluster).
3. The compute asks Unity Catalog whether you may read the table, and where it is.
4. Unity Catalog checks your privileges and returns the location with a **short-lived, down-scoped storage credential**. This is credential vending. Your own identity never needs access to the storage account.
5. The compute reads the transaction log, chooses the relevant Parquet files, reads them directly from ADLS and computes the result.
6. Results return through the control plane, or directly from storage for large results.

Step 4 is why Unity Catalog can enforce row and column rules. If people had direct storage access, they could bypass it.

### Workspace types

The documentation now describes two types. **Classic workspaces**, shown as **Hybrid workspaces** in the Azure portal, support both classic and serverless compute and have a workspace storage account in your subscription. **Serverless workspaces** use only serverless compute and default storage managed by Databricks, while still connecting to your own ADLS accounts.

A classic workspace also creates a **managed resource group** in your subscription. Databricks owns its contents. Do not add, lock or delete resources in it, because Azure Policy rules that block Databricks from creating VMs there are a common cause of clusters failing to start.

### How you are billed

You receive two kinds of charge:

- **DBUs (Databricks Units):** a measure of processing capability per hour. The DBU rate depends on workload type: jobs compute is cheaper than all-purpose compute, and serverless rates include the infrastructure.
- **Azure infrastructure:** VMs, managed disks, IP addresses, bandwidth and storage. For classic compute this appears separately on your Azure bill.

```text
Classic cost    = DBUs x DBU rate  +  VM hours x VM rate  +  disks and network
Serverless cost = DBUs x serverless DBU rate  (+ networking where applicable)
```

The classic mistake is comparing DBU rates alone and concluding that serverless is more expensive. Compare total cost, including idle time and startup time.

### The medallion architecture

Most Databricks teams organise tables into three layers:

| Layer | Contents | Rules | KiranaKart example |
|---|---|---|---|
| Bronze | Raw data as received, with ingestion metadata | Append only; no business logic; keep enough to replay | `bronze.orders_raw` |
| Silver | Cleaned, typed, deduplicated, conformed | One row per business entity or event | `silver.orders` |
| Gold | Aggregated or modelled for consumers | Business definitions live here | `gold.daily_store_revenue` |

The value is **recoverability**. When a bug corrupts silver, you fix the code and rebuild from bronze without asking the source system for data again. The layers are a convention, not a product feature. Adding a fourth layer or skipping one is fine when you can explain the reason.

## Learn by example

**Problem.** KiranaKart's finance team queries revenue from Azure SQL, data scientists read CSV exports from a storage account, and the two numbers disagree every Monday.

**Naive solution.** Add a nightly job that exports the SQL table to CSV for the data scientists.

**What goes wrong.** The export runs at 02:00, but late cancellations update orders until 06:00. A failed export leaves half the files. The CSVs turn `order_id` into text and lose decimal precision. Permissions are set twice.

**Improved solution.** Keep one governed table and let both teams read it.

*SQL · Not executed here*

```sql
-- One table, one definition of revenue, one place to set permissions
CREATE OR REPLACE TABLE kirana_dev.gold.daily_store_revenue AS
SELECT CAST(order_ts AS DATE)  AS order_date,
       store_id,
       COUNT(*)                AS delivered_orders,
       SUM(total_amount)       AS revenue
FROM   kirana_dev.silver.orders
WHERE  status = 'DELIVERED'
GROUP  BY ALL;

GRANT USE CATALOG ON CATALOG kirana_dev TO `finance`;
GRANT USE SCHEMA, SELECT ON SCHEMA kirana_dev.gold TO `finance`;
```

The same logic on the sample data:

*SQL · Tested on local Spark*

```sql
SELECT CAST(order_ts AS DATE) AS order_date, store_id,
       COUNT(*) AS delivered_orders, SUM(total_amount) AS revenue
FROM orders
WHERE status = 'DELIVERED' AND order_ts < '2026-09-06'
GROUP BY ALL
ORDER BY order_date, store_id;
```

**Output (from an actual run)**

| order_date | store_id | delivered_orders | revenue |
|---|---|---|---|
| 2026-09-02 | 1 | 1 | 179.00 |
| 2026-09-02 | 2 | 1 | 685.00 |
| 2026-09-03 | 1 | 1 | 124.00 |
| 2026-09-04 | 1 | 1 | 172.00 |
| 2026-09-05 | 1 | 1 | 301.00 |

Finance queries it from Power BI through a SQL warehouse. Data scientists call `spark.read.table("kirana_dev.gold.daily_store_revenue")`. Both see the same committed version.

## Lab: map your own workspace

1. In your workspace, open **Catalog** and list the catalogs you can see. Run `SELECT current_metastore(), current_catalog(), current_user();`.
2. Create a small table, then find where it is stored:

*SQL · Not executed here*

```sql
CREATE OR REPLACE TABLE kirana_dev.practice.hello AS SELECT 1 AS id, 'day one' AS note;
DESCRIBE EXTENDED kirana_dev.practice.hello;   -- note Type, Location, Provider
DESCRIBE HISTORY  kirana_dev.practice.hello;   -- version 0 is your CREATE
```

3. If you have an Azure subscription, create a Premium workspace in the portal. On the **Networking** tab, note that Secure Cluster Connectivity defaults to **Yes**. After deployment, open the managed resource group and identify each resource.
4. **Check:** `DESCRIBE EXTENDED` shows `Type: MANAGED` and `Provider: delta`.
5. **Clean up:** `DROP TABLE kirana_dev.practice.hello;` and delete the Azure workspace if you will not use it this week.

## Decision table

| Situation | Choose | Avoid when |
|---|---|---|
| New platform, no special network constraints | Serverless-first in a classic (hybrid) workspace | You need GPUs with custom images, RDDs or R |
| Strict rule that all compute stays in your subscription | Classic compute with VNet injection | Team cannot manage networking |
| Separate dev and prod | Separate workspaces, same metastore, separate catalogs | You have one small team and no production data |
| Many small business units | Catalog per domain, shared workspaces | Units need separate billing or admin control, in which case use separate workspaces |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Cluster fails to start with a cloud provider error | VM quota exhausted in the region, or an Azure Policy blocks the managed resource group | Request quota, change VM family, exempt the managed resource group |
| Two teams see different table lists | Workspaces attached to different metastores, or missing `BROWSE`/`USE CATALOG` | Check `current_metastore()` in both, then check grants |
| Users read files directly and bypass masking | They were given storage roles on the ADLS account | Remove direct storage roles; use Unity Catalog volumes and tables |
| Bill is much higher than the DBU estimate | VM, disk and network cost was ignored | Estimate total cost, then track both Azure and DBU spend |

## Check yourself

**1. (Recall) Where does Unity Catalog run?** In the control plane. It stores metadata and permissions and issues short-lived credentials. Table data stays in object storage.

**2. (Recall) What is the difference between an account and a workspace?** The account is the organisation-wide container for identity, billing, metastores and workspaces. A workspace is an environment within it for running work.

**3. (Recall) Name the three medallion layers and the rule for each.** Bronze keeps raw data append-only. Silver holds cleaned, typed, deduplicated entities. Gold holds modelled or aggregated data for consumers.

**4. (Applied) A classic cluster is running. Which two bills does it affect?** The Databricks DBU charge and the Azure charge for VMs, disks and network.

**5. (Applied) Can a workspace in Central India attach to a metastore in West Europe?** No. A metastore is linked to workspaces in the same region. Use sharing or replication across regions.

**6. (Applied) Why does a user not need a storage role to query a managed table?** Unity Catalog checks privileges and vends a temporary credential to the compute, not to the user.

**7. (Scenario) Security asks for proof that no inbound ports are open on clusters. What do you show?** That secure cluster connectivity is enabled. Clusters have no public IP and start an outbound connection on 443 to the control plane relay.

**8. (Scenario) A manager wants to delete the managed resource group to save money. What do you say?** Do not. It contains the resources that Databricks needs for the workspace, so deleting it breaks the workspace. Reduce cost through auto-termination, sizing and serverless.

## Interview questions

**1. Walk me through the Azure Databricks architecture.**
*Strong answer:* "There is a control plane that Databricks runs, containing the web app, scheduler and Unity Catalog. Data processing happens in a compute plane. Classic compute runs as VMs in my subscription and virtual network, connecting outbound on 443 to a relay. Serverless compute runs in Databricks' account in the same region. Data stays in ADLS in open formats in both cases. When a query runs, compute asks Unity Catalog for authorisation and receives a short-lived scoped credential, then reads the files directly."
*Follow-up:* "What data does the control plane hold?" Notebook source, job definitions, query history, metadata, and some query results. That is why customer-managed keys exist for managed services.
*Weak answer:* "It is Spark on Azure with notebooks." It names a feature and shows no understanding of boundaries.

**2. Why a lakehouse and not Synapse or Snowflake plus a data lake?**
*Strong answer:* "The main benefit is one copy of data with one permission model for SQL, streaming and ML. I would still choose a dedicated warehouse if the workload is purely SQL, the team has deep skills there, and no ML or streaming is planned, because migration cost would outweigh the benefit."
*Follow-up:* "What did you lose?" Honest answers include more tuning choices, more platform knowledge needed, and weaker support for very high-concurrency millisecond lookups without an additional serving layer.
*Weak answer:* "Lakehouse is modern and cheaper." There is no condition and no trade-off.

**3. When would you refuse serverless?**
*Strong answer:* "When the workload needs something it does not support: RDD APIs, R, custom containers, or `processingTime` streaming triggers in jobs. Also when policy requires compute inside our subscription. Otherwise I start with serverless, because idle and startup time usually dominate small and spiky workloads."
*Follow-up:* "How do you prove it is cheaper?" Run the same job both ways for a week and compare total cost from `system.billing.usage` plus the Azure VM cost.
*Weak answer:* "Serverless is always better because there is nothing to manage."

**4. How would you separate dev, test and production?**
*Strong answer:* "Separate workspaces for blast radius and admin control, one metastore per region, and separate catalogs per environment with workspace-catalog binding, so that the prod catalog is not reachable from the dev workspace. Production runs as service principals and is deployed only through CI/CD."
*Follow-up:* "How do developers test with realistic data?" Read-only access to masked production data, or shallow clones of permitted tables.
*Weak answer:* "Different folders in one workspace."

**5. Explain medallion architecture. When is it a bad idea?**
*Strong answer:* "It gives replay and separation of concerns. It is a bad idea when applied mechanically: three copies of a small reference table, or a low-latency path where each hop adds delay. For fraud alerts I would go from the event stream straight to a serving table, and land bronze in parallel for audit."
*Follow-up:* "Where do you deduplicate?" In silver, because bronze must stay a faithful record of what arrived.
*Weak answer:* "Bronze is raw, silver is clean, gold is aggregated", with nothing about why.

## Recap

- The control plane manages; the compute plane processes; storage is separate and yours.
- Classic compute runs in your subscription, serverless runs in Databricks' account.
- Unity Catalog vends short-lived credentials, which is why users never need storage roles.
- Total cost is DBUs plus Azure infrastructure for classic, and DBUs only for serverless compute.
- Medallion layers exist so you can rebuild.

**Sources:** [High-level architecture](https://learn.microsoft.com/en-us/azure/databricks/getting-started/high-level-architecture), [Components](https://learn.microsoft.com/en-us/azure/databricks/getting-started/concepts), [Secure cluster connectivity](https://learn.microsoft.com/en-us/azure/databricks/security/network/classic/secure-cluster-connectivity), [Serverless limitations](https://learn.microsoft.com/en-us/azure/databricks/compute/serverless/limitations)
