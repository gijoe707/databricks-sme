# Day 18: OpenSharing, Clean Rooms, Lakehouse Federation and Marketplace

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 35–36, Python 35–36), 15 min speaking practice

## Outcomes

You can share data outside your company without copying it, choose between sharing, federation and ingestion, and explain what a clean room protects and what it does not.

## Why it matters

Copying files to partners by SFTP is still common, and it is expensive, late and impossible to revoke. A senior engineer should replace it with a governed share, and also know when not to.

## Lesson

### OpenSharing (formerly Delta Sharing)

OpenSharing is an open protocol for giving others **read-only, live** access to data without copying it. The provider keeps the data. The recipient reads it with short-lived access to the files.

| Object | Meaning |
|---|---|
| **Share** | A read-only collection of tables, views, volumes, models, notebooks and more |
| **Recipient** | The organisation that receives it |
| **Provider** | The organisation that shares it |

| Mode | Recipient | Authentication | Can share |
|---|---|---|---|
| **Databricks-to-Databricks (D2D)** | Has a Unity Catalog workspace | Secure identifier between metastores; no token | Tables, views, volumes, models, notebooks |
| **Databricks-to-Open** | Any platform: Spark, pandas, Power BI | Bearer token credential file or OIDC federation | Tabular data |

*SQL · Not executed here*

```sql
-- Provider
CREATE SHARE brand_sales COMMENT 'Weekly sales for brand partners';
ALTER SHARE brand_sales ADD TABLE kirana_prod.gold.brand_weekly_sales
  PARTITION (brand = 'NandiFresh') AS partners.nandi_weekly_sales;
CREATE RECIPIENT nandifresh USING ID 'azure:centralindia:<recipient-metastore-uuid>';
GRANT SELECT ON SHARE brand_sales TO RECIPIENT nandifresh;

-- Recipient (D2D)
CREATE CATALOG kirana_partner USING SHARE kiranakart.brand_sales;
SELECT * FROM kirana_partner.partners.nandi_weekly_sales;
```

**Sharing per partner without one table each.** Share a view that filters by a recipient property:

*SQL · Not executed here*

```sql
CREATE VIEW gold.brand_sales_shared AS
SELECT * FROM gold.brand_weekly_sales WHERE brand = current_recipient('brand');
ALTER RECIPIENT nandifresh SET PROPERTIES ('brand' = 'NandiFresh');
```

**History and change data.** Tables shared `WITH HISTORY` allow time travel and streaming reads. With change data feed, recipients can load only what changed.

**What you must manage:**

- Revoke with `REVOKE SELECT ON SHARE` or by dropping the recipient. Access stops for future reads, but data that was already copied is gone.
- Open recipients hold a token. Set an expiry and rotate it, and prefer OIDC federation.
- **Egress cost.** Reads across regions or clouds create network charges, usually for the provider. A partner that reads 10 TB a day in another cloud can surprise you. Consider a replica in their region.
- Audit: `system.access.audit` records reads by recipients.

### Databricks Marketplace

Marketplace is a catalogue of shared data, models and applications built on the same protocol. As a consumer, you get weather or demographic data as a catalog, without a pipeline. As a provider, you can publish privately or publicly.

### Clean Rooms

A **clean room** lets several parties compute on combined data **without seeing each other's rows**.

Example: KiranaKart and a dairy brand want to know how many of the brand's loyalty members bought milk after an advertisement. Neither may give its customer list to the other.

1. Both contribute tables to a clean room, which runs in an isolated environment managed by Databricks.
2. A notebook with the agreed logic is added, and the other party can review it.
3. It runs on serverless compute. Only agreed outputs leave.

Every participant must use Databricks, with Unity Catalog and serverless enabled. Clean Rooms are not available on Free Edition.

**What it does not protect against:** an approved notebook that outputs too much detail. If results can be grouped by pincode and hour, a group of one person is an identity. Require minimum group sizes, for example 50, and review the code. The technology isolates; people still approve the question.

### Lakehouse Federation

Federation queries external data **in place** through a **foreign catalog**, governed by Unity Catalog.

| | Query federation | Catalog federation |
|---|---|---|
| How | Sends SQL to the source over JDBC and pushes filters down | Reads the source's tables directly in object storage |
| Sources | PostgreSQL, MySQL, SQL Server, Oracle, Snowflake, BigQuery and others | Hive metastore, Snowflake, Microsoft OneLake and others |
| Compute | Source database and Databricks | Databricks only |
| Writes | Read-only | Read-only |
| Fits | Ad hoc queries, small lookups, proof of concept | Migration, or a long-term hybrid |

*SQL · Not executed here*

```sql
CREATE CONNECTION pg_orders TYPE postgresql
OPTIONS (host 'pg.kirana.internal', port '5432', user 'reader', password secret('kv-prod', 'pg-reader'));

CREATE FOREIGN CATALOG pg_live USING CONNECTION pg_orders OPTIONS (database 'orders');
SELECT status, COUNT(*) FROM pg_live.public.orders WHERE created_at >= current_date() GROUP BY status;
```

**Pushdown is everything.** If the filter is pushed down, the source returns a few rows. If it is not, for example because of an unsupported function, the entire table travels over JDBC. Always check with `EXPLAIN` or the query profile.

Federation also puts analytical load on a production database. Point the connection at a read replica, and never let dashboards refresh against the primary.

### Microsoft Fabric and OneLake

Many Azure companies use both. Options for interoperability: catalog federation from Databricks to OneLake; OneLake shortcuts or mirrored Unity Catalog tables on the Fabric side; and open sharing to Power BI. Choose one **owner** for each table. Two platforms writing to the same table is the pattern to refuse. Feature availability here changes often, so check both vendors' documentation.

### Choosing

```text
Do you need the data in your own tables?
 |- No, occasional and small          -> Query federation
 |- No, it lives in another catalog   -> Catalog federation
 |- Another company owns it           -> OpenSharing
 |- Nobody may see the raw rows       -> Clean Room
 |- Yes: heavy joins, history, SLA    -> Ingest (Lakeflow Connect, CDC)
```

## Learn by example

**Problem.** KiranaKart sends weekly sales to 60 brands as CSV files over SFTP. Files are late, brands complain about formats, one brand once received a competitor's file, and nobody can revoke old files.

**Naive solution.** Automate the SFTP export with a job per brand.

**What goes wrong.** Sixty jobs to maintain, 60 copies, and the wrong-file risk remains.

**Improved solution.** One gold table, one filtered view and recipients as configuration:

| Before | After |
|---|---|
| 60 export jobs | 1 pipeline |
| Weekly files | Live data |
| Isolation depends on the right folder | Isolation depends on one view filter, tested automatically |
| No revocation | `REVOKE` |
| No usage information | Audit of each read |

The test that matters most:

*SQL · Tested on local Spark*

```sql
WITH brand_sales AS (SELECT p.brand, SUM(i.quantity * i.unit_price) AS revenue
                     FROM order_items i JOIN products p USING (product_id) GROUP BY p.brand),
recipient AS (SELECT 'NandiFresh' AS brand)        -- stands in for current_recipient('brand')
SELECT COUNT(*) AS rows_visible, COUNT_IF(b.brand <> 'NandiFresh') AS leaked_rows, MAX(revenue) AS revenue
FROM brand_sales b WHERE b.brand = (SELECT brand FROM recipient);
```

**Output (from an actual run)**

| rows_visible | leaked_rows | revenue |
|---|---|---|
| 1 | 0 | 1480.00 |

Also test a recipient whose property is **missing**. `brand = NULL` returns no rows, which is the safe failure. If someone had written `brand <> 'X'` or used `COALESCE`, the failure would leak.

Brands without Databricks connect Power BI or pandas with the open protocol. A few very small brands may still want a CSV by email. Serve them from the same view.

## Lab

1. Create a share with a small gold table, and inspect it with `DESCRIBE SHARE` and `SHOW ALL IN SHARE`.
2. Create an open recipient with a one-day token lifetime. Read the table from Python on your computer with the `delta-sharing` package.
3. Revoke, and read again to see the error.
4. If you have a PostgreSQL or Azure SQL database, create a foreign catalog. Compare the plans of a pushed-down filter and one with an unsupported function.
5. **Check:** find your reads in `system.access.audit`.
6. **Clean up:** drop the recipient, share and connection.

## Decision table

| Situation | Choose | Not |
|---|---|---|
| Partner on Databricks | D2D share | Files |
| Partner on another platform | Open sharing with OIDC or a short token | A user account in your workspace |
| Joint analysis on private lists | Clean Room | Exchanging hashed emails |
| Dashboard on an operational database | Ingest with CDC | Federation to the primary |
| Internal team in the same metastore | `GRANT` | A share |
| Internal team in another region | D2D share, with egress in mind | Copying by hand |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Large unexpected egress cost | Cross-cloud recipient scans full tables | Cluster and filter; regional replica; agree on limits |
| Recipient cannot read a table | Client does not support deletion vectors or another feature | Upgrade client; check compatibility of table features |
| Federated query takes an hour | No pushdown | Rewrite predicates; ingest instead |
| Production database slows down at 09:00 | Dashboards on federation | Replica or ingestion |
| Partner still has data after revocation | They copied it | Contract terms; share aggregates |

## Check yourself

**1. (Recall) Is a share writable?** No, it is read-only for recipients.

**2. (Recall) What do all Clean Room participants need?** Databricks workspaces with Unity Catalog and serverless.

**3. (Recall) What is a foreign catalog?** A Unity Catalog object that mirrors an external database or catalog for read-only queries.

**4. (Applied) Two teams in one metastore want to exchange data. Sharing?** No. Use `GRANT`.

**5. (Applied) How do you give 60 partners different rows from one table?** A view with `current_recipient()` and recipient properties.

**6. (Applied) When is catalog federation cheaper than query federation?** When it can read files in object storage directly, so no source compute is used.

**7. (Scenario) A partner asks for customer-level data "for analysis". Response?** Ask for the purpose, offer aggregates or a clean room, and involve the privacy team. Do not decide alone.

**8. (Scenario) A federated query works, then fails under load.** The source has connection limits. Reduce parallelism, use a replica, or ingest.

## Interview questions

**1. How would you share data with an external partner?**
*Strong answer:* "OpenSharing. If they use Databricks, D2D needs no tokens and can include volumes and models. Otherwise the open protocol with federation or short-lived tokens. I share a view with only the agreed columns, filtered by recipient, audit the reads and plan for egress cost."
*Follow-up:* "What if they insist on files?" Export from the same governed view, with a checksum and an expiry, and record the exception.
*Weak answer:* "Give them read access to the storage container."

**2. Federation or ingestion?**
*Strong answer:* "Federation for exploration, small lookups and migration. Ingestion when queries are frequent, need history, join large tables, or have an SLA, because federation is limited by the source and by pushdown. I often begin with federation to prove the value, then ingest."
*Follow-up:* "How do you detect that it is time to ingest?" Query frequency, source load and latency in the query history.
*Weak answer:* "Federation, because there is no ETL."

**3. What problem do clean rooms solve?**
*Strong answer:* "Two parties need a joint result, but neither may see the other's rows. The clean room runs approved code in an isolated environment and releases only agreed output. The remaining risk is the output itself, so I require minimum group sizes and code review."
*Follow-up:* "Why not hash emails and exchange them?" Both sides know the emails and can hash them, so a match reveals a person.
*Weak answer:* "They are secure rooms for data."

**4. How is sharing priced and secured?**
*Strong answer:* "The recipient pays for its own compute. The provider stores one copy and usually pays egress if data leaves the region or cloud. Security is a grant on the share, short-lived URLs for files, token or federated identity for open recipients, and audit logs."
*Follow-up:* "Can a recipient share it further?" Not through the share object by default, but they can copy what they read. That is a contract matter.
*Weak answer:* "It is free."

**5. A company uses Fabric and Databricks. How do you avoid chaos?**
*Strong answer:* "One owner per dataset, open formats, and read-only access for the other side through shortcuts, mirroring or federation. Define where each workload runs, for example engineering in Databricks and self-service BI in Fabric. Put permissions and metric definitions in one place, because two semantic layers will diverge."
*Follow-up:* "What if both teams write the same table?" Refuse, or split it into two tables with clear ownership.
*Weak answer:* "Move everything to one platform", without a view on cost or people.

## Recap

- Share live data with OpenSharing; do not copy files.
- D2D needs no tokens; open recipients do, or OIDC.
- Clean rooms protect inputs. You must protect outputs.
- Federation depends on pushdown.
- Same metastore: use `GRANT`, not a share.

**Sources:** [OpenSharing](https://learn.microsoft.com/en-us/azure/databricks/opensharing/), [Clean Rooms](https://learn.microsoft.com/en-us/azure/databricks/clean-rooms/), [Federation](https://learn.microsoft.com/en-us/azure/databricks/query-federation/)
