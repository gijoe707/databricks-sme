# Day 15: Unity Catalog

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 29–30, Python 29–30), 15 min speaking practice

## Outcomes

You can explain the object model and privilege inheritance without hesitation, set up governed access to ADLS from end to end, choose between managed and external tables, and design a catalog structure for a company.

## Why it matters

Unity Catalog touches everything on the platform, and senior engineers are expected to design it, not only use it. "User X gets permission denied. Debug it" is a common interview exercise and a weekly production event.

## Lesson

### The object model

```text
Metastore (one per region)
 |-- Catalog                         kirana_prod
 |     |-- Schema                    silver
 |           |-- Table, view, materialized view, streaming table
 |           |-- Volume              (files)
 |           |-- Function            (SQL or Python UDF)
 |           |-- Model, feature, secret
 |-- Storage credential              identity used to reach storage
 |-- External location               path + storage credential
 |-- Service credential              identity for other Azure services
 |-- Connection                      external database or service
 |-- Share, recipient, provider      OpenSharing
```

### Privileges and inheritance

Three rules cover most questions:

1. **Access to a table needs three grants:** `USE CATALOG` on the catalog, `USE SCHEMA` on the schema and `SELECT` on the table. The two `USE` privileges give no data access. They only allow passage.
2. **Privileges are inherited downward, including to future objects.** `GRANT SELECT ON CATALOG` covers every table that exists or will be created in it.
3. **There is no simple `DENY` for table access.** To exclude something, grant lower down. ABAC `DENY` policies exist in Beta but are currently scoped to the `MANAGE ACCESS CONTROL` privilege.

*SQL · Not executed here*

```sql
GRANT USE CATALOG ON CATALOG kirana_prod TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA kirana_prod.gold TO `analysts`;
GRANT BROWSE ON CATALOG kirana_prod TO `account users`;     -- discover metadata, not data
SHOW GRANTS `analysts` ON SCHEMA kirana_prod.gold;
```

| Privilege | Allows |
|---|---|
| `BROWSE` | See that objects exist, with metadata, without `USE` grants |
| `SELECT` | Read |
| `MODIFY` | Insert, update and delete (finer `INSERT`, `UPDATE` and `DELETE` privileges are in Beta) |
| `CREATE TABLE`, `CREATE SCHEMA` | Create inside the parent |
| `EXECUTE` | Call a function or model |
| `READ VOLUME`, `WRITE VOLUME` | Files |
| `MANAGE` | Manage privileges, transfer ownership, drop, without being the owner |
| `ALL PRIVILEGES` | Everything except `MANAGE`, `EXTERNAL USE LOCATION` and `EXTERNAL USE SCHEMA` |

**Ownership.** Every object has an owner with full control. Make owners **groups**, not people. When an employee leaves, a personal owner becomes an incident.

**Views** run with the owner's rights on the underlying tables. A user needs `SELECT` on the view, but not on its base tables. This makes views an access control tool. On older dedicated compute, this behaves differently, so test on the compute that your users have.

### Reaching ADLS

```text
Access connector for Azure Databricks   (Azure resource holding a managed identity)
   -> role "Storage Blob Data Contributor" on the storage account or container
      -> Storage credential in Unity Catalog  (refers to the access connector)
         -> External location  (abfss path + credential)
            -> External tables, external volumes, managed storage for catalogs
```

*SQL · Not executed here*

```sql
-- After creating the access connector, role assignment and storage credential:
CREATE EXTERNAL LOCATION landing_prod
URL 'abfss://landing@kiranadata.dfs.core.windows.net/'
WITH (STORAGE CREDENTIAL kirana_mi);

GRANT READ FILES ON EXTERNAL LOCATION landing_prod TO `ingestion-engineers`;
```

**Why a managed identity instead of a service principal secret?** There is no secret to store or rotate, and it can reach storage accounts that sit behind a firewall through trusted access.

A **service credential** is the same idea for non-storage services such as Event Hubs or Key Vault.

### Managed and external tables

| | Managed | External |
|---|---|---|
| Data location | Chosen by Unity Catalog in managed storage | Your path |
| `DROP TABLE` | Data is removed after a retention period; `UNDROP` is possible within it | Only metadata is removed |
| Formats | Delta, Iceberg | Delta, Parquet, CSV, JSON and others |
| Predictive optimisation | Yes | No |
| Automatic clustering, catalog commits | Yes | No |
| Access from other engines | Through open APIs | Directly by path as well |

**Managed is the recommended default.** The old argument for external tables was "we keep control of our files". Managed tables are also stored in your own storage account in an open format, and external engines can use them through the Iceberg REST and Unity Catalog APIs. Use external tables when another system must write to that exact path, or as a step in a migration.

Do not let any other principal access managed storage directly, because that bypasses access control and auditing.

### Volumes

A **volume** is governed storage for files: `/Volumes/<catalog>/<schema>/<volume>/path`. It replaces DBFS mounts. Use volumes for landing files, checkpoints, libraries, images and exports.

### Compute and enforcement

Governance is enforced by compute that supports it: standard access mode, serverless and SQL warehouses, and dedicated compute with some conditions. Legacy "no isolation shared" clusters do not enforce it. If one is left running with a storage key, your model has a hole.

### Designing catalogs

The catalog is the main unit of isolation. Common structures:

| Pattern | Example | Fits |
|---|---|---|
| Environment | `dev`, `test`, `prod` | Small companies |
| **Environment and domain** | `prod_sales`, `prod_supply`, `dev_sales` | Medium to large |
| Data product | `prod_customer360` | Data mesh |

Then:

- Give each production catalog its own managed storage location, so that data is separated physically as well as logically.
- **Bind** production catalogs to production workspaces. Even a user with `SELECT` cannot then read them from the dev workspace.
- Grant to groups that are defined in Entra ID and synchronised at the account level.
- Run jobs as service principals. People get no write access to production schemas.

### Lineage and discovery

Unity Catalog captures table and column lineage automatically from queries, jobs and pipelines. It is visible in Catalog Explorer and in `system.access.table_lineage` and `column_lineage`. It answers two questions: "What breaks if I change this column?" and "Where did this number come from?" It cannot see work that happens outside Databricks unless that lineage is added.

Good comments and tags have become more important, because Genie and other agents read them to interpret data.

### Migrating from Hive metastore

The legacy `hive_metastore` had workspace scope, a two-level namespace and no real isolation. Migration covers groups, storage credentials, tables, views, code, and jobs. The UCX toolkit from Databricks Labs helps with assessment and migration, but it is not covered by formal support. Day 25 has the plan.

## Learn by example

**Problem.** KiranaKart has 14 workspaces. Each team mounted the same storage account with one shared key. An intern overwrote a finance folder.

**Naive solution.** Rotate the key and send an email that asks people to be careful.

**What goes wrong.** Anyone who can run a notebook still has the whole account. There is no record of who read what. The next accident is only a matter of time.

**Improved solution.**

*SQL · Not executed here*

```sql
-- 1. Isolation: one catalog per environment and domain, with its own storage
CREATE CATALOG kirana_prod_finance MANAGED LOCATION 'abfss://finance@kiranaprod.dfs.core.windows.net/';
ALTER CATALOG kirana_prod_finance OWNER TO `finance-data-owners`;

-- 2. Only the pipeline writes
GRANT USE CATALOG ON CATALOG kirana_prod_finance TO `sp-finance-pipeline`;
GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA kirana_prod_finance.silver TO `sp-finance-pipeline`;

-- 3. People read gold only
GRANT USE CATALOG ON CATALOG kirana_prod_finance TO `finance-analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA kirana_prod_finance.gold TO `finance-analysts`;

-- 4. Evidence
SELECT event_time, user_identity.email, action_name, request_params
FROM system.access.audit
WHERE service_name = 'unityCatalog' AND event_date >= current_date() - 7
ORDER BY event_time DESC LIMIT 100;
```

Then remove the mounts, disable shared key access on the storage account, and bind the catalog to the production workspace.

### Debugging "permission denied"

Check in this order:

1. **Who** is running it? A job runs as its configured identity, not as you.
2. `USE CATALOG`, then `USE SCHEMA`, then `SELECT`: `SHOW GRANTS` at each level.
3. Is the user in the group at the **account** level? Workspace-local groups do not work in Unity Catalog.
4. Is the catalog **bound** to other workspaces only?
5. Does the compute support Unity Catalog? Check the access mode.
6. For paths: which external location covers this path, and does the managed identity have the Azure role?
7. Is there a storage firewall? A `403` from storage is different from a Unity Catalog error.

## Lab

1. Create a schema, a table and a group (or use another test user). Grant only `SELECT`, and read the error. Add `USE SCHEMA`, then `USE CATALOG`, reading the error each time.
2. Create a view over the table and grant only the view.
3. Create a volume, upload a CSV and read it with `read_files`.
4. Drop a managed table, then run `UNDROP TABLE`.
5. Open lineage for `gold.daily_store_revenue` in Catalog Explorer.
6. **Azure option:** create an access connector, assign the role on one container, and create the credential and external location. Remove them afterwards.
7. **Check:** you can state the minimum grants for a pipeline that reads bronze and writes silver.

## Decision table

| Need | Use |
|---|---|
| New table | Managed Delta |
| Files that another system also writes to | External volume |
| Libraries, checkpoints, internal files | Managed volume |
| Access to Event Hubs or Key Vault | Service credential |
| Hide production from the dev workspace | Workspace-catalog binding |
| Let people find data without reading it | `BROWSE` |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| User has `SELECT` but is denied | Missing `USE CATALOG` or `USE SCHEMA` | Grant them |
| New tables are invisible to analysts | Granted per table | Grant at schema level |
| Location overlaps with another | External locations and managed storage cannot overlap | One clear layout of containers |
| Job fails after an employee leaves | Personal owner or `run_as` | Group ownership, service principals |
| Data deleted with a table | Managed table dropped | `UNDROP` within the retention period |

## Check yourself

**1. (Recall) Which grants are needed to read one table?** `USE CATALOG`, `USE SCHEMA` and `SELECT`.

**2. (Recall) What is an external location?** A storage path combined with a storage credential, on which privileges are granted.

**3. (Recall) What does `ALL PRIVILEGES` not include?** `MANAGE`, `EXTERNAL USE LOCATION` and `EXTERNAL USE SCHEMA`.

**4. (Applied) You grant `SELECT` on a catalog today. Tomorrow a schema is added. Can the group read it?** Yes, privileges are inherited by future objects. They still need the `USE` privileges, which also inherit if granted on the catalog.

**5. (Applied) Where should streaming checkpoints be stored?** In a volume or governed external location with restricted access.

**6. (Applied) How do you let a user query a view but not its base table?** Grant `SELECT` on the view only, plus `USE` on its schema and catalog.

**7. (Scenario) Two business units legally must not share an administrator. Design it.** Separate catalogs, owners, storage accounts and workspaces. A metastore admin sees across them, so do not assign that role, or give it to a neutral group.

**8. (Scenario) An auditor asks who read the salary table in October.** Query `system.access.audit` and `table_lineage` for that table and period. Mention the retention limit (395 days free) and that audit logs are in Public Preview.

## Interview questions

**1. Explain Unity Catalog to a new team lead.**
*Strong answer:* "It is one governance layer for tables, files, models and functions across all workspaces in a region. It has a three-level namespace, inherited privileges, and storage access through identities it manages, so people never hold storage keys. Because every access passes through it, we get auditing and lineage without extra work."
*Follow-up:* "What does it not do?" It does not govern access that goes directly to storage, and it does not make data correct or well described by itself.
*Weak answer:* "It is a metastore."

**2. Managed or external tables?**
*Strong answer:* "Managed by default: automatic optimisation, `UNDROP`, better commits and no path-level bypass. The data is still in our own storage account in an open format. I use external tables only when another system must write to the path, or temporarily during migration."
*Follow-up:* "Is that lock-in?" The files are Parquet with open metadata, and other engines read them through open APIs. The dependency is on the catalog, which I would state honestly.
*Weak answer:* "External, so that we keep the data if we drop the table."

**3. Design access for 300 users, 5 domains and 3 environments.**
*Strong answer:* "One catalog per environment and domain, so 15. Groups in Entra ID per domain and role: owners, engineers, readers. Grants at schema level. Service principals per domain for jobs. Production catalogs are bound to production workspaces. Sensitive columns are handled with tags and ABAC policies, not separate tables. All in Terraform, reviewed like code."
*Follow-up:* "An analyst needs data from another domain." An access request to that domain's owners, granted to a group, with an expiry date where possible.
*Weak answer:* "I would give each team its own workspace."

**4. A job gets a 403 reading ADLS, but the notebook works. Why?**
*Strong answer:* "Different identity or network. The job may run as a service principal without `READ FILES` or `SELECT`. Or it runs on serverless, while my notebook runs on a classic cluster inside the VNet, so the storage firewall blocks serverless. The error text tells me whether Unity Catalog or Azure Storage refused."
*Follow-up:* "How do you fix the serverless case?" Allow the `AzureDatabricksServerless` service tag through a network security perimeter, or use a private endpoint.
*Weak answer:* "I would add permissions to the storage account."

**5. How does credential vending work, and why is it better than mounts?**
*Strong answer:* "Compute asks Unity Catalog for a specific table. After the privilege check it returns a token limited to that path and operation, valid for a short time. A mount stored one identity for a whole container, available to everyone in the workspace, with no per-user audit."
*Follow-up:* "Can external engines use it?" Yes, with `EXTERNAL USE SCHEMA`, through the open APIs.
*Weak answer:* "Mounts are deprecated."

## Recap

- Three grants to read a table: `USE CATALOG`, `USE SCHEMA`, `SELECT`.
- Privileges are inherited, including by future objects.
- Access connector, storage credential, external location: in that order.
- Managed tables by default.
- Groups own objects; service principals run jobs.

**Sources:** [Unity Catalog](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/), [Manage privileges](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/manage-privileges/), [Privilege reference](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/manage-privileges/privileges), [Best practices](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/best-practices), [Managed identities](https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-storage/azure-managed-identities), [Managed tables](https://learn.microsoft.com/en-us/azure/databricks/tables/managed)
