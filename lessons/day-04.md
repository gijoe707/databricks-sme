# Day 4: PySpark and Spark SQL in depth

**Time:** 75 min lesson, 45 min lab, 45 min drills (SQL 7–8, Python 7–8), 15 min speaking practice

## Outcomes

You can write idiomatic transformations with joins, windows, nested data and higher-order functions, choose the right type of UDF, and structure code so that it can be tested.

## Why it matters

Live coding rounds use this material. The usual failure is not an unknown function. It is getting NULLs, duplicates or window frames subtly wrong while under pressure.

## Lesson

### DataFrame essentials

*PySpark · Tested on local Spark*

```python
from pyspark.sql import functions as F
orders = spark.table("orders")
out = (orders
    .where(F.col("status") == "DELIVERED")
    .withColumns({
        "order_date": F.to_date("order_ts"),
        "minutes": F.timestamp_diff("MINUTE", "order_ts", "delivered_ts")})
    .groupBy("store_id")
    .agg(F.count("*").alias("orders"),
         F.round(F.avg("minutes"), 1).alias("avg_minutes"),
         F.count_if(F.col("minutes") > 25).alias("late"))
    .orderBy("store_id"))
out.show()
```

**Output (from an actual run)**

```text
+--------+------+-----------+----+
|store_id|orders|avg_minutes|late|
+--------+------+-----------+----+
|       1|    10|       16.0|   1|
|       2|     6|       20.8|   1|
|       3|     5|       26.2|   2|
|       4|     5|       22.2|   2|
+--------+------+-----------+----+
```

Habits that read as senior:

- Use `withColumns` with a dictionary instead of a loop of `withColumn` calls. Hundreds of chained calls build a very deep plan and can slow the driver.
- Give schemas explicitly for production reads. Inference costs an extra pass and can change between days.
- Refer to columns by name with `F.col`. It avoids ambiguity after joins.

### NULL semantics

SQL uses three-valued logic: true, false and unknown. `NULL = NULL` is unknown, not true. These follow from that:

| Expression | Behaviour |
|---|---|
| `WHERE city <> 'Delhi'` | Drops rows where city is NULL |
| `x NOT IN (subquery)` | Returns no rows if the subquery contains any NULL |
| `COUNT(col)` and `COUNT(*)` | The first ignores NULLs, the second does not |
| `SUM` over no rows | NULL, not 0 |
| Join on NULL keys | Never matches; use `<=>` (null-safe equality) when it should |

*SQL · Tested on local Spark*

```sql
SELECT (SELECT COUNT(*) FROM customers WHERE customer_id NOT IN (SELECT referred_by FROM customers)) AS not_in_result,
       (SELECT COUNT(*) FROM customers c WHERE NOT EXISTS
            (SELECT 1 FROM customers r WHERE r.referred_by = c.customer_id))                        AS not_exists_result;
```

**Output (from an actual run)**

| not_in_result | not_exists_result |
|---|---|
| 0 | 6 |

Both queries ask "how many customers referred nobody?" `NOT IN` returns 0, because `referred_by` contains NULLs. Use `NOT EXISTS` or a left anti join.

### Joins beyond inner and left

- **Left semi:** rows from the left that have a match. It never duplicates left rows. It is the DataFrame form of `EXISTS`.
- **Left anti:** rows from the left with no match. It is the form of `NOT EXISTS`.
- **Range join:** a condition such as `event_ts BETWEEN start_ts AND end_ts`. Without an equality key, Spark compares pairs. Add an equality key (customer, or a day bucket) or use the range join optimisation on Databricks.

**Fan-out** is the most common silent bug. Joining `orders` to `payments` duplicates an order that has two payment attempts, and `SUM(total_amount)` is then too high. Before any join, ask: *is the key unique on the side I am joining to?* Then test it.

*SQL · Tested on local Spark*

```sql
SELECT (SELECT SUM(total_amount) FROM orders)                                             AS correct_total,
       (SELECT SUM(o.total_amount) FROM orders o LEFT JOIN payments p USING (order_id))   AS after_fan_out;
```

**Output (from an actual run)**

| correct_total | after_fan_out |
|---|---|
| 11952.00 | 12674.00 |

### Window functions

A window function computes across related rows without collapsing them.

```text
function() OVER (PARTITION BY who ORDER BY when  ROWS | RANGE BETWEEN start AND end)
```

- `ROW_NUMBER` gives unique numbers. `RANK` leaves gaps after ties. `DENSE_RANK` does not.
- `LAG` and `LEAD` read previous and next rows.
- With `ORDER BY` and no explicit frame, the default frame is `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. **RANGE includes ties**, so a running total jumps for rows with equal order values. Write `ROWS` explicitly.
- `LAST_VALUE` with the default frame returns the current row (or its last tie), which surprises people. Use a full frame or reverse the ordering.

`QUALIFY` filters on a window result without a subquery:

*SQL · Tested on local Spark*

```sql
SELECT customer_id, order_id, order_ts, total_amount
FROM orders
WHERE status = 'DELIVERED'
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts DESC, order_id DESC) = 1
ORDER BY customer_id LIMIT 4;
```

**Output (from an actual run)**

| customer_id | order_id | order_ts | total_amount |
|---|---|---|---|
| 1 | 1023 | 2026-11-01 08:25:00 | 220.00 |
| 2 | 1024 | 2026-11-02 19:35:00 | 516.00 |
| 3 | 1025 | 2026-11-03 10:45:00 | 370.00 |
| 4 | 1029 | 2026-11-09 21:20:00 | 208.00 |

Two warnings. A window without `PARTITION BY` moves all rows to one task. And always add a unique tie-breaker, such as `order_id`, to the ordering, or the result can differ between runs.

### Nested data and higher-order functions

Arrays, maps and structs avoid needless joins and explodes. Higher-order functions work on arrays in place:

*SQL · Tested on local Spark*

```sql
WITH baskets AS (
  SELECT order_id, collect_list(named_struct('pid', product_id, 'amt', quantity * unit_price)) AS lines
  FROM order_items GROUP BY order_id)
SELECT order_id,
       size(lines)                                                AS n_lines,
       aggregate(lines, CAST(0 AS DECIMAL(22,2)), (acc, x) -> CAST(acc + x.amt AS DECIMAL(22,2))) AS basket_value,
       transform(filter(lines, x -> x.amt >= 400), x -> x.pid)    AS big_ticket_products
FROM baskets ORDER BY basket_value DESC LIMIT 3;
```

**Output (from an actual run)**

| order_id | n_lines | basket_value | big_ticket_products |
|---|---|---|---|
| 1010 | 2 | 1260.00 | [110] |
| 1021 | 2 | 985.00 | [110] |
| 1008 | 2 | 935.00 | [108] |

`explode` creates a row per element and drops rows whose array is empty or NULL. `explode_outer` keeps them.

### User-defined functions, in order of preference

| Type | How it runs | Use when |
|---|---|---|
| Built-in function | Native engine, Photon | Always first |
| SQL UDF (Unity Catalog) | Inlined into the plan | Shared business logic expressible in SQL |
| Pandas UDF | Python, Arrow batches | Vectorised numeric or ML code |
| Python UDF | Python, row by row (Arrow-optimised in newer versions) | Complex logic, small volume |
| Unity Catalog Python UDF | Python, isolated, governed | Sharing Python logic with SQL users |

*SQL · Not executed here*

```sql
-- Governed, shareable and inlined: no performance penalty
CREATE OR REPLACE FUNCTION kirana_dev.silver.delivery_band(minutes INT)
RETURNS STRING
COMMENT 'Standard delivery SLA band'
RETURN CASE WHEN minutes IS NULL THEN 'NOT_DELIVERED'
            WHEN minutes <= 15 THEN 'FAST'
            WHEN minutes <= 25 THEN 'ON_TIME' ELSE 'LATE' END;

GRANT EXECUTE ON FUNCTION kirana_dev.silver.delivery_band TO `analysts`;
```

A pandas UDF receives and returns a pandas Series:

*Python · Not executed here*

```python
import pandas as pd
from pyspark.sql import functions as F

@F.pandas_udf("double")
def zscore_capped(s: pd.Series) -> pd.Series:
    # Runs per Arrow BATCH, not per group: this mean is a batch mean. See the warning below.
    return ((s - s.mean()) / s.std()).clip(-3, 3)
```

> That function contains a deliberate bug worth remembering. A Series-to-Series pandas UDF is called on arbitrary batches, so statistics inside it depend on batch size. For per-group logic use `groupBy().applyInPandas`, or a window with built-in `avg` and `stddev`.

### Writing testable transformations

Separate reading, transforming and writing. Transformations become pure functions from DataFrame to DataFrame, chained with `DataFrame.transform`.

*PySpark · Tested on local Spark*

```python
from pyspark.sql import DataFrame, functions as F, Window
from pyspark.testing import assertDataFrameEqual

def with_delivery_minutes(df: DataFrame) -> DataFrame:
    return df.withColumn("minutes", F.timestamp_diff("MINUTE", "order_ts", "delivered_ts"))

def keep_latest(df: DataFrame, key: str, order_col: str, tie: str) -> DataFrame:
    w = Window.partitionBy(key).orderBy(F.desc(order_col), F.desc(tie))
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")

src = spark.createDataFrame(
    [(1, "a", "2026-01-01"), (1, "b", "2026-01-02"), (2, "c", "2026-01-01")], "id int, v string, d string")
expected = spark.createDataFrame([(1, "b", "2026-01-02"), (2, "c", "2026-01-01")], "id int, v string, d string")
assertDataFrameEqual(src.transform(keep_latest, "id", "d", "v"), expected)
print("test passed")
```

**Output (from an actual run)**

```text
test passed
```

### Performance-aware SQL

- `UNION ALL` instead of `UNION`, unless you need deduplication. `UNION` shuffles.
- `approx_count_distinct` when 2 to 5% error is acceptable. Exact distinct counts shuffle every distinct value.
- Filter on raw columns: `order_ts >= '2026-10-01'` can skip files. `date_format(order_ts, 'yyyy-MM') = '2026-10'` may not.
- `GROUP BY ALL` and `SELECT * EXCEPT (col)` keep long queries readable.

## Learn by example

**Problem.** For each customer, find the longest streak of consecutive orders delivered within 20 minutes.

**Naive solution.** Collect each customer's orders into Python and loop.

**What goes wrong.** It works on 30 rows. On 2 billion it either overloads the driver or, inside a UDF, holds a large customer's history in memory in Python.

**Improved solution.** This is a gaps-and-islands problem. The difference between two row numbers is constant within a streak.

*SQL · Tested on local Spark*

```sql
WITH d AS (
  SELECT customer_id, order_ts, order_id,
         timestampdiff(MINUTE, order_ts, delivered_ts) <= 20 AS fast
  FROM orders WHERE status = 'DELIVERED'),
g AS (
  SELECT customer_id, fast,
         ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts, order_id)
       - ROW_NUMBER() OVER (PARTITION BY customer_id, fast ORDER BY order_ts, order_id) AS island
  FROM d)
SELECT customer_id, MAX(streak) AS longest_fast_streak
FROM (SELECT customer_id, island, COUNT(*) AS streak FROM g WHERE fast GROUP BY customer_id, island)
GROUP BY customer_id ORDER BY longest_fast_streak DESC, customer_id LIMIT 5;
```

**Output (from an actual run)**

| customer_id | longest_fast_streak |
|---|---|
| 1 | 6 |
| 4 | 3 |
| 2 | 2 |
| 3 | 2 |
| 5 | 1 |

Trace customer 1 by hand once. You will be asked to explain this technique, and memorised versions fall apart at the first "why does that work?"

## Lab

1. Load `code/setup_kirana.sql` in a notebook.
2. Write, in both SQL and PySpark: the top two products by revenue in each category, including ties. Decide between `RANK` and `ROW_NUMBER` and justify it.
3. Create the `delivery_band` SQL UDF and use it in a query.
4. Write a test for `with_delivery_minutes`, covering a NULL `delivered_ts`.
5. **Check:** SQL and PySpark results match under `assertDataFrameEqual`.

## Decision table

| Need | Use | Not |
|---|---|---|
| "Has any matching row" | Semi join or `EXISTS` | Inner join followed by `DISTINCT` |
| Latest row per key | `ROW_NUMBER` + `QUALIFY`, or `max_by` for a few columns | Self-join on `MAX(ts)` |
| Per-group Python logic | `applyInPandas` | Plain pandas UDF |
| Shared business rule | SQL UDF in Unity Catalog | Copy-pasted `CASE` |
| Approximate uniques | `approx_count_distinct` | `COUNT(DISTINCT)` on billions |

## Common mistakes and failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Totals too high after adding a join | Fan-out from a non-unique key | Aggregate or deduplicate the many side first |
| `NOT IN` returns nothing | NULL in the subquery | `NOT EXISTS` or anti join |
| Running total repeats the same value | Default `RANGE` frame with ties | `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` |
| `AMBIGUOUS_REFERENCE` after a join | Same column name on both sides | Join with `USING` or a list of names, or alias |
| Rows vanish after `explode` | Empty or NULL arrays | `explode_outer` |

## Check yourself

**1. (Recall) What does a left semi join return?** Left rows that have at least one match, without duplication and without right columns.

**2. (Recall) Difference between `RANK` and `DENSE_RANK`?** `RANK` leaves gaps after ties, `DENSE_RANK` does not.

**3. (Recall) What is the default window frame when `ORDER BY` is present?** `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`.

**4. (Applied) Return the average basket value including orders with NULL totals as zero.** `AVG(COALESCE(total_amount, 0))`. Plain `AVG` ignores NULLs, which gives a different answer. Confirm which one the business wants.

**5. (Applied) Why add `order_id` to a window's `ORDER BY`?** To make the order deterministic when timestamps tie.

**6. (Applied) Which UDF type has no performance penalty?** A SQL UDF, because it is inlined into the query plan.

**7. (Scenario) Revenue jumped 7% after a release that only added a payment method column. What happened?** The join to payments fanned out for orders with several payment attempts.

**8. (Scenario) A pandas UDF gives different answers on two cluster sizes. Why?** It computes statistics per Arrow batch, and batch composition changed.

## Interview questions

**1. Find duplicate customers by email and keep the oldest account.**
*Strong answer:* "First I would clarify the rule: are emails case-insensitive, and is NULL a duplicate of NULL? Then `ROW_NUMBER() OVER (PARTITION BY lower(trim(email)) ORDER BY signup_date, customer_id)`, keep 1, and keep all rows with NULL emails separately."
*Follow-up:* "What about orders that point to removed customer IDs?" Build a mapping from old ID to surviving ID and update foreign keys, instead of only deleting.
*Weak answer:* `SELECT DISTINCT email`. It loses the other columns and the rule.

**2. What is the difference between `ROWS` and `RANGE`?**
*Strong answer:* "`ROWS` counts physical rows. `RANGE` uses values of the ordering column, so all ties are included together. For running totals I use `ROWS`. `RANGE` with an interval is right for 'last 7 days', because it handles missing days."
*Follow-up:* "Write a 7-day moving sum with missing dates." `SUM(x) OVER (ORDER BY d RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW)`.
*Weak answer:* "They are the same."

**3. How do you unit test Spark code?**
*Strong answer:* "I keep transformations as pure functions, build small DataFrames in the test, and compare with `assertDataFrameEqual` and `assertSchemaEqual`. A session-scoped fixture provides Spark. I/O is tested separately in an integration environment. I cover NULLs, duplicates, empty input and boundary times."
*Follow-up:* "How do you test a streaming job?" Test the transformation as batch, then run the stream with `availableNow` on a small input and a temporary checkpoint.
*Weak answer:* "I run it on dev and check the counts."

**4. Explain `transform`, `filter` and `aggregate` on arrays. Why use them instead of `explode`?**
*Strong answer:* "They process array elements inside the row. `explode` followed by `groupBy` multiplies rows and adds a shuffle to put them back. Higher-order functions avoid both."
*Follow-up:* "When is explode better?" When you need to join elements to another table, or the analysis is at element level.
*Weak answer:* "They are shorter to write."

**5. A query uses `SELECT DISTINCT` everywhere. What does that tell you?**
*Strong answer:* "Usually that a join fans out and someone is hiding the duplicates. I would find the join with the non-unique key and fix the grain, because `DISTINCT` costs a shuffle and can also remove legitimate duplicates."
*Follow-up:* "How do you find it?" Count rows and distinct keys before and after each join.
*Weak answer:* "It ensures clean data."

## Recap

- State the grain before every join. Fan-out is the most common silent bug.
- `NOT IN` with NULLs returns nothing.
- Write window frames explicitly and add a tie-breaker.
- Prefer built-ins, then SQL UDFs, then pandas UDFs, then Python UDFs.
- Pure DataFrame functions make testing simple.

**Sources:** [User-defined functions](https://learn.microsoft.com/en-us/azure/databricks/udf/), [Unity Catalog UDFs](https://learn.microsoft.com/en-us/azure/databricks/udf/unity-catalog), [QUALIFY clause](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-syntax-qry-select-qualify), [PySpark testing](https://spark.apache.org/docs/latest/api/python/getting_started/testing_pyspark.html)
