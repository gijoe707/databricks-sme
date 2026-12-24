# Day 16: Fine-grained governance and privacy

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 31–32, Python 31–32), 15 min speaking practice

## Outcomes

You can apply row filters, column masks and ABAC policies, choose a de-identification method, and carry out a provable erasure request across a medallion architecture.

## Why it matters

India's Digital Personal Data Protection Act and the EU's GDPR make privacy an engineering requirement. Few candidates can explain how to *prove* deletion from a table with time travel and deletion vectors. You will.

> This lesson describes engineering controls. It is not legal advice. Retention periods and lawful bases come from your legal or privacy team.

## Lesson

### Four layers of control

| Layer | Question it answers | Tool |
|---|---|---|
| Object | Can you query this table? | `GRANT` |
| Row | Which rows do you see? | Row filter |
| Column | Which values do you see? | Column mask |
| Policy | How do we apply this to thousands of tables? | ABAC with governed tags |

Filters and masks do not grant access. They restrict what a person with `SELECT` can see.

### Row filters and column masks on one table

*SQL · Not executed here*

```sql
CREATE OR REPLACE FUNCTION governance.city_filter(city STRING) RETURNS BOOLEAN
RETURN is_account_group_member('ops-national')
    OR EXISTS (SELECT 1 FROM governance.user_city m WHERE m.user_email = session_user() AND m.city = city_filter.city);

ALTER TABLE silver.customers SET ROW FILTER governance.city_filter ON (city);

CREATE OR REPLACE FUNCTION governance.mask_email(email STRING) RETURNS STRING
RETURN CASE WHEN is_account_group_member('pii-readers') THEN email
            ELSE regexp_replace(email, '^[^@]+', '***') END;

ALTER TABLE silver.customers ALTER COLUMN email SET MASK governance.mask_email;
```

The older alternative is a **dynamic view** with `CASE WHEN is_account_group_member(...)`. It still works, but it creates a second object, and people with access to the base table bypass it. Masks stay attached to the table.

### Attribute-based access control

Per-table filters do not scale. With 3,000 tables, someone forgets one. **ABAC** attaches one policy to a catalog or schema, and matches tables and columns by **governed tags**.

*SQL · Not executed here*

```sql
-- 1. Tag the data. 'pii' is a governed tag defined at account level.
ALTER TABLE kirana_prod.silver.customers ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER TABLE kirana_prod.silver.customers ALTER COLUMN phone SET TAGS ('pii' = 'phone');

-- 2. One function for the logic
CREATE FUNCTION governance.redact(v STRING) RETURNS STRING RETURN '[REDACTED]';

-- 3. One policy for the whole catalog, including tables created next year
CREATE POLICY mask_pii ON CATALOG kirana_prod
COMMENT 'Redact PII for everyone except approved readers'
COLUMN MASK governance.redact
TO `account users` EXCEPT `pii-readers`
FOR TABLES
MATCH COLUMNS has_tag('pii') AS c
ON COLUMN c;
```

| | Table-level filter or mask | ABAC policy |
|---|---|---|
| Scope | One table | Catalog, schema or table (metastore level in Beta) |
| New tables | Must be configured | Covered automatically once tagged |
| Who can remove it | Table owner | Only policy owners at the higher level |
| Needs | `ALTER TABLE` | Governed tags; Runtime 16.4 or above, or serverless |

**The weak point moves to tagging.** An untagged column is an unprotected column. Protect against that with automatic data classification, a check in CI that fails when a column named like `%email%` has no tag, and a secure-by-default pattern in which untagged tables are restricted.

Tags are inherited from catalog and schema to tables, but **column tags are not inherited** and must be set directly. ABAC also has `GRANT` policies, and `DENY` policies in Beta.

### Performance of filters

The function runs as part of each query. Keep it simple: prefer SQL to Python functions, avoid subqueries on large tables, and use columns that are clustered so that skipping still works. A mapping table should be small enough to broadcast.

### De-identification methods

| Method | Reversible | Joinable | Example | Risk |
|---|---|---|---|---|
| Suppression | No | No | Remove the column | Loses use |
| Generalisation | No | Partly | Age 34 becomes 30–39; pincode 560001 becomes 560xxx | Combinations can still identify |
| Hashing | No in theory | Yes | `sha2(phone, 256)` | **Phone numbers can be guessed by brute force** |
| Hash with a secret key (pepper) | No without the key | Yes | `sha2(concat(phone, secret), 256)` | Key management |
| Tokenisation | Yes, through a vault | Yes | `tok_9f3a` | The vault becomes the critical asset |
| Encryption | Yes, with key | Only if deterministic | `aes_encrypt` | Key management |

Unkeyed hashing of a low-entropy value is the common mistake:

*Python · Tested*

```python
import hashlib, hmac, itertools
h = lambda s: hashlib.sha256(s.encode()).hexdigest()
leaked = h("98450" + "12345")                      # a "protected" 10-digit phone number, known operator prefix
found = next(n for n in ("98450" + "".join(d) for d in itertools.product("0123456789", repeat=5)) if h(n) == leaked)
print("recovered from plain SHA-256:", found)
keyed = hmac.new(b"secret-from-key-vault", b"9845012345", "sha256").hexdigest()
print("keyed hash cannot be matched without the key:", all(h("98450" + f"{i:05d}") != keyed for i in range(100_000)))
```

**Output (from an actual run)**

```text
recovered from plain SHA-256: 9845012345
keyed hash cannot be matched without the key: True
```

All 100,000 candidates were tested almost instantly. All ten billion possible phone numbers are within reach of one graphics card. Use a keyed hash with the key in Key Vault, and call the result **pseudonymised**, not anonymous. Pseudonymised data is still personal data under GDPR.

### Finding personal data in batches and streams

You can protect only what you know. Two methods complement each other.

**Data Classification** in Unity Catalog scans the tables of a catalog, finds classes such as email address or phone number, and can set tags automatically. An ABAC policy on these tags then takes effect without further work. The scan is incremental and looks at *tables*, so it always runs after the data has arrived.

**A check in the pipeline** acts before the data becomes visible. It is important for free text, because a support ticket can contain a phone number that no column name announces. Write it as a function from DataFrame to DataFrame. Then the same code runs in a batch job, in a stream and in a pipeline:

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F

PATTERNS = {"email": r"[\w.+-]+@[\w-]+\.[\w.]+", "phone": r"(?:\+91[ -]?)?\b[6-9]\d{4}[ -]?\d{5}\b"}

def redact(df, column):
    """Replaces known patterns and records what was found."""
    found = [F.when(F.col(column).rlike(p), F.lit(name)) for name, p in PATTERNS.items()]
    out = df.withColumn("pii_found", F.array_compact(F.array(*found)))
    for name, p in PATTERNS.items():
        out = out.withColumn(column, F.regexp_replace(column, p, f"<{name}>"))
    return out

msgs = spark.createDataFrame([(1, "Call me on 98765 43210"), (2, "asha@example.com, order 1012 is late"), (3, "Paid 2670 rupees")], "id int, body string")
redact(msgs, "body").orderBy("id").show(truncate=False)
```

**Output (from an actual run)**

```text
+---+---------------------------+---------+
|id |body                       |pii_found|
+---+---------------------------+---------+
|1  |Call me on <phone>         |[phone]  |
|2  |<email>, order 1012 is late|[email]  |
|3  |Paid 2670 rupees           |[]       |
+---+---------------------------+---------+
```

For a stream, the call is the same: `redact(spark.readStream.table("bronze.tickets"), "body")`. The order number and the amount stay, because the pattern asks for ten digits that start with 6 to 9. Patterns do not find names or addresses. For those, use `ai_mask` on the remaining text, and calculate its cost first. Measure both kinds of errors on some hundred labelled texts: a missed phone number is a risk, and a redacted order number makes the ticket useless.

### Erasure requests

Deleting one person from a lakehouse takes more than `DELETE`:

```text
1. DELETE from bronze, silver and gold        -> hidden from queries
2. REORG TABLE ... APPLY (PURGE)              -> rows behind deletion vectors are physically removed
3. Wait for the retention period, then VACUUM -> old files are removed, and time travel ends
4. Source files, Event Hubs, exports, clones, shares, feature tables, vector indexes, model training sets
5. Record the evidence
```

*SQL · Not executed here*

```sql
CREATE TABLE IF NOT EXISTS governance.erasure_requests (
  request_id STRING, customer_id INT, requested_at TIMESTAMP, status STRING, completed_at TIMESTAMP);

MERGE INTO bronze.orders_raw t
USING (SELECT customer_id FROM governance.erasure_requests WHERE status = 'APPROVED') r
ON t.customer_id = r.customer_id WHEN MATCHED THEN DELETE;

REORG TABLE bronze.orders_raw APPLY (PURGE);
VACUUM bronze.orders_raw;       -- removes files older than the retention threshold (default 7 days)
```

Practical design points:

- **Batch the requests** weekly. A `DELETE` per person on a 10 TB table is expensive.
- **Cluster by customer key**, or keep personal data in one narrow table so that few files are touched.
- **Streaming readers** of a table fail when rows are deleted. Use `skipChangeCommits` downstream, and propagate the delete separately.
- Materialized views reflect the delete at the next refresh. Their storage also needs purging.
- Set a **short retention** on tables with personal data, so that step 3 finishes within the legal deadline.
- Orders may need to be **kept** for tax law. Then remove or pseudonymise the identity and keep the transaction.

**Crypto-shredding** is an alternative for very large or immutable stores: encrypt each person's data with their own key, then destroy the key. All copies become unreadable at once. The cost is key management and slower queries.

### Retention with auto-TTL

**Auto-TTL** deletes expired rows from managed tables, based on a timestamp column. It runs the delete, purge and vacuum in the background and needs predictive optimisation. Timing is not exact: the documentation gives up to 6 days plus the retention setting between expiry and permanent removal. Allow for this when you promise a deadline.

### Data quality monitoring

Governance includes trust. **Anomaly detection** watches the freshness and completeness of every table in a schema, using its history. **Data profiling** (formerly Lakehouse Monitoring) computes statistics and drift for chosen tables.

## Learn by example

**Problem.** A customer asks KiranaKart to delete their data. The team runs `DELETE FROM silver.customers WHERE customer_id = 3` and closes the ticket. Three weeks later, the customer receives a promotion.

**What went wrong.** Four copies survived: bronze still had the raw records, and a full refresh recreated silver; `gold.marketing_audience` was a separate table; the CSV that was exported to the email vendor was not in anybody's list; and a late CDC update inserted the row again.

**Improved solution.** Build a **data map** first, from lineage. Then process and verify:

*SQL · Not executed here*

```sql
-- Which tables received data from customers? Ask lineage instead of people.
SELECT DISTINCT target_table_full_name FROM system.access.table_lineage
WHERE source_table_full_name = 'kirana_prod.silver.customers'
  AND event_date >= current_date() - 90 AND target_table_full_name IS NOT NULL;

-- Evidence: zero rows now, and no older version that can still show them
SELECT COUNT(*) FROM silver.customers WHERE customer_id = 3;
SELECT version, timestamp, operation, operationMetrics FROM (DESCRIBE HISTORY silver.customers)
WHERE operation IN ('DELETE', 'MERGE', 'REORG', 'VACUUM START', 'VACUUM END');
```

Add a suppression list that ingestion checks, so that late events cannot bring the person back. It must hold as little as possible, for example a keyed hash of the ID.

## Lab

1. Add a mask and a row filter to `practice.customers`. Test with a group you belong to and one you do not.
2. Create a governed tag and an ABAC policy on a test schema. Create a **new** table with that tag and confirm that it is protected without more work.
3. Run the full erasure for customer 3. After `DELETE`, query the previous version and see the person. Then purge and vacuum.
4. **Check:** explain why the previous version is still readable directly after step 3 with default retention.
5. **Clean up:** drop the policy, functions and test tables.

## Decision table

| Need | Use |
|---|---|
| Few tables, owner-managed | Table-level filter or mask |
| Company-wide PII rule | ABAC policy on catalogs |
| Regional managers see their city | Row filter with a mapping table |
| Join on phone without exposing it | Keyed hash |
| Support staff must see the original sometimes | Mask with an exempt group, or tokenisation |
| Delete events after one year | Auto-TTL |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Masked column visible in another table | Copy created without a tag | Tag at creation; classification scan |
| Slow queries after a row filter | Python UDF or large lookup | SQL function, small mapping table |
| Deleted person returns | Late events or a refresh from bronze | Delete in bronze first; suppression list |
| `VACUUM` ran, but data remains | Rows were only marked by deletion vectors | `REORG ... APPLY (PURGE)` first |
| Mask breaks a join | The mask changed the key | Join on a surrogate key; do not mask keys |

## Check yourself

**1. (Recall) Do row filters grant access?** No. They only restrict rows for people who already have `SELECT`.

**2. (Recall) Are column tags inherited from the table?** No. They must be set on the column.

**3. (Recall) What does `REORG ... APPLY (PURGE)` do?** Rewrites files to remove rows that were marked by deletion vectors.

**4. (Applied) Why is SHA-256 on a phone number weak?** There are few possible values, so all can be hashed and compared.

**5. (Applied) Which advantage does ABAC have when a table owner is careless?** The owner cannot remove a policy that is defined at a higher level.

**6. (Applied) With retention of 7 days, when can you claim physical deletion?** After purge, and after `VACUUM` has run once the old files are past retention: more than 7 days later.

**7. (Scenario) Data scientists need order patterns, but not identities.** Give them a table with a keyed pseudonym, generalised location and age, no free text, and a separate grant. Assess whether combinations could identify a person.

**8. (Scenario) Legal says delete; finance says keep invoices for 8 years.** Both can be right. Keep the financial record with minimum identity, remove the profile and marketing data, and record the legal basis for what stays.

## Interview questions

**1. How do you protect PII across thousands of tables?**
*Strong answer:* "Classify automatically, tag with governed tags, and attach ABAC mask policies at catalog level with an exempt group. New tagged tables are covered at once. The risk moves to missing tags, so I add a CI check, classification scans and a report of suspicious untagged columns."
*Follow-up:* "Does it affect performance?" A little. Simple SQL functions are inlined; I avoid Python and large lookups.
*Weak answer:* "I would create masked views for each table."

**2. Execute a right-to-erasure request in a Delta lakehouse.**
*Strong answer:* "Find all copies through lineage and a data map. Delete in bronze first, propagate downstream, purge deletion vectors, and vacuum after retention. Then handle sources, exports, shares and ML artefacts, prevent re-insertion, and store evidence."
*Follow-up:* "Retention is 30 days, and the law allows 30." Then retention is too long for that table. Shorten it, or isolate personal data in a table with short retention.
*Weak answer:* "`DELETE` and then `VACUUM`." It misses the purge, the other layers and retention.

**3. ABAC or RBAC?**
*Strong answer:* "RBAC decides who can reach which objects, and suits stable structures. ABAC decides by attributes of data and user, and suits rules such as 'mask PII everywhere'. I combine them: grants for access, ABAC for sensitive content."
*Follow-up:* "How do you test policies?" A test principal per persona, with automated queries that assert masked output.
*Weak answer:* "ABAC is newer."

**4. What is the difference between anonymisation and pseudonymisation?**
*Strong answer:* "Pseudonymised data can be linked back with extra information such as a key, so it remains personal data. Anonymous data cannot reasonably be linked to a person by anyone. True anonymisation is hard, because combinations such as pincode, birth date and gender can identify people."
*Follow-up:* "Give an example of failure." A dataset without names but with home-to-work travel patterns.
*Weak answer:* "Both hide names."

**5. A manager sees too few rows. How do you debug?**
*Strong answer:* "Check which filters and policies apply to the table, evaluate the filter function as that user, check the mapping table and account group membership, and check whether the job ran as another identity. I would reproduce as a test user, not by removing the filter in production."
*Follow-up:* "How do you prevent it?" Tests per persona and an alert when a mapped user sees zero rows.
*Weak answer:* "Remove the filter to check."

## Recap

- `GRANT` opens the door; filters and masks limit what is seen inside.
- ABAC scales, but only as well as your tags.
- Plain hashes of phone numbers are not protection.
- Erasure = delete, purge, wait, vacuum, across every copy, with evidence.
- Pseudonymised data is still personal data.

**Sources:** [ABAC](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/), [Core concepts](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/core-concepts), [CREATE POLICY](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-syntax-ddl-create-policy), [ABAC or table-level](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/abac-vs-rls-cm), [Delete records](https://learn.microsoft.com/en-us/azure/databricks/security/privacy/gdpr-delta), [Auto-TTL](https://learn.microsoft.com/en-us/azure/databricks/tables/operations/auto-ttl), [Data quality monitoring](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/data-quality-monitoring/)
