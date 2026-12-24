# Part 4: SQL practice, 60 problems

**How to use this part.** Do two problems a day, as listed in the calendar. Read the problem and the expected output, set a timer (10 minutes for warm-up, 15 for medium, 25 for hard), and write your query before you look at the hint. Then compare it with the solution, and say the follow-up answer aloud.

**Data.** All problems use the KiranaKart sample tables from Part 0 (`code/setup_kirana.sql`), unless the query defines its own small table. "Revenue" always means the `total_amount` of orders with status `DELIVERED`, unless a problem says otherwise. The solutions were run on Spark, and the outputs are copied from those runs. Problems that use `MERGE` were run on DuckDB, whose syntax is the same for these statements.

**A checklist before you say "done"** in an interview: What is the grain of the result? What happens with NULL? What happens with ties? Could a join multiply rows? Which groups are missing because they have no data?

## Warm-up: problems 1 to 15

### SQL 1. Large orders with customer names

**Problem.** List delivered orders of ₹900 or more with the customer's name, the highest amount first.

**Input.** `orders`, `customers`

**Expected output (from an actual run)**

| order_id | name | total_amount |
|---|---|---|
| 1010 | Neha Joshi | 1260.00 |
| 1021 | Divya Menon | 985.00 |
| 1008 | Karan Gill | 935.00 |

**Hint.** Filter on two conditions, then join on the key.

*SQL · Tested on local Spark*

```sql
SELECT o.order_id, c.name, o.total_amount
FROM orders o
JOIN customers c ON c.customer_id = o.customer_id
WHERE o.status = 'DELIVERED' AND o.total_amount >= 900
ORDER BY o.total_amount DESC, o.order_id;
```

**Why it works.** Each order has exactly one customer, so the join cannot multiply rows. The second sort key makes the order stable when amounts are equal.

**Alternative.** A `LEFT JOIN` would also keep orders whose customer is missing. In a data quality check, that is what you want to see.

**Performance.** Both filters are applied before the join. On a large table, clustering by date does not help this query, because it has no date filter. Ask whether "all time" is really intended.

**Follow-up.** *"What if a customer row exists twice?"* Every order of that customer appears twice. Test the uniqueness of the join key before you trust a sum.

### SQL 2. Revenue by city

**Problem.** Show revenue and number of delivered orders for each store city, highest revenue first. Include each city's share of the total in percent.

**Input.** `orders`, `stores`

**Expected output (from an actual run)**

| city | orders | revenue | pct |
|---|---|---|---|
| Mumbai | 6 | 3325.00 | 31.1 |
| Delhi | 5 | 3029.00 | 28.3 |
| Bengaluru | 10 | 3002.00 | 28.1 |
| Hyderabad | 5 | 1335.00 | 12.5 |

**Hint.** A window function can sum over the aggregated result.

*SQL · Tested on local Spark*

```sql
SELECT s.city, COUNT(*) AS orders, SUM(o.total_amount) AS revenue,
       ROUND(100 * SUM(o.total_amount) / SUM(SUM(o.total_amount)) OVER (), 1) AS pct
FROM orders o JOIN stores s USING (store_id)
WHERE o.status = 'DELIVERED'
GROUP BY s.city
ORDER BY revenue DESC;
```

**Why it works.** The inner `SUM` creates one value per city. The outer `SUM(...) OVER ()` runs after `GROUP BY`, and adds up all cities.

**Alternative.** Calculate the total in a CTE and cross join it. This is longer, but some teams find it easier to read.

**Performance.** The window without `PARTITION BY` moves all rows to one task. That is harmless here, because only four rows exist after the aggregation.

**Follow-up.** *"Is this the city of the store or of the customer?"* The store. A customer from Delhi can order in Mumbai while travelling. Always ask.

### SQL 3. Customers without a delivered order

**Problem.** Find customers who have never received an order. Show also how many orders they attempted.

**Input.** `customers`, `orders`

**Expected output (from an actual run)**

| customer_id | name | attempts |
|---|---|---|
| 11 | Uday Pillai | 0 |
| 12 | Zoya Mirza | 1 |

**Hint.** Look for the absence of a match, not for a NULL in the data.

*SQL · Tested on local Spark*

```sql
SELECT c.customer_id, c.name,
       (SELECT COUNT(*) FROM orders a WHERE a.customer_id = c.customer_id) AS attempts
FROM customers c
LEFT ANTI JOIN orders o ON o.customer_id = c.customer_id AND o.status = 'DELIVERED'
ORDER BY c.customer_id;
```

**Why it works.** An anti join returns rows of the left table that have no match. The status is part of the join condition, so a customer with only cancelled orders remains in the result.

**Alternative.** `WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE …)` is standard SQL and works in every database.

**Performance.** Spark can broadcast the smaller side, or do a sort-merge anti join. It stops at the first match for each key.

**Follow-up.** *"Why not `NOT IN`?"* If the subquery returns one NULL, `NOT IN` returns no rows at all. Problem 15 shows this.

### SQL 4. Products that never sold

**Problem.** List products that do not appear in any delivered order.

**Input.** `products`, `order_items`, `orders`

**Expected output (from an actual run)**

| product_id | name | category | unit_price |
|---|---|---|---|
| 112 | Saffron 1g | Staples | 650.00 |

**Hint.** First build the set of sold products.

*SQL · Tested on local Spark*

```sql
WITH sold AS (
  SELECT DISTINCT i.product_id
  FROM order_items i JOIN orders o USING (order_id)
  WHERE o.status = 'DELIVERED')
SELECT p.product_id, p.name, p.category, p.unit_price
FROM products p LEFT ANTI JOIN sold s USING (product_id)
ORDER BY p.product_id;
```

**Why it works.** Two steps with one meaning each: which products sold, and which are left.

**Alternative.** `SELECT product_id FROM products EXCEPT SELECT product_id FROM sold`, joined back for the names.

**Performance.** `DISTINCT` is not needed for a correct anti join, but it reduces the rows before the shuffle.

**Follow-up.** *"Is unsold the same as unwanted?"* No. The product may have been out of stock, or new. Compare with inventory before you remove it from the range.

### SQL 5. Orders per store in columns

**Problem.** One row per store: total orders, delivered, cancelled, and the cancellation rate in percent. Include stores without orders.

**Input.** `stores`, `orders`

**Expected output (from an actual run)**

| store_id | city | orders | delivered | cancelled | cancel_pct |
|---|---|---|---|---|---|
| 1 | Bengaluru | 12 | 10 | 1 | 8.3 |
| 2 | Mumbai | 7 | 6 | 1 | 14.3 |
| 3 | Delhi | 6 | 5 | 1 | 16.7 |
| 4 | Hyderabad | 5 | 5 | 0 | 0 |

**Hint.** Conditional aggregation, starting from the table that contains all stores.

*SQL · Tested on local Spark*

```sql
SELECT s.store_id, s.city,
       COUNT(o.order_id) AS orders,
       COUNT_IF(o.status = 'DELIVERED') AS delivered,
       COUNT_IF(o.status = 'CANCELLED') AS cancelled,
       ROUND(100 * COUNT_IF(o.status = 'CANCELLED') / NULLIF(COUNT(o.order_id), 0), 1) AS cancel_pct
FROM stores s LEFT JOIN orders o USING (store_id)
GROUP BY s.store_id, s.city
ORDER BY s.store_id;
```

**Why it works.** `COUNT(o.order_id)` counts only matched rows. `COUNT(*)` would count 1 for a store without orders. `NULLIF` avoids a division by zero, which is an error in ANSI mode.

**Alternative.** `SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END)` works in every database.

**Performance.** One pass over the data, instead of one query per status.

**Follow-up.** *"Order 1030 is only PLACED. Should it count in the denominator?"* For a daily report, probably not, because its result is unknown. Agree on the definition first.

### SQL 6. Delivery time by store

**Problem.** For each store, show average and maximum delivery time in minutes, and the share of deliveries within 20 minutes.

**Input.** `orders`

**Expected output (from an actual run)**

| store_id | deliveries | avg_min | max_min | pct_within_20 |
|---|---|---|---|---|
| 1 | 10 | 16 | 31 | 90 |
| 2 | 6 | 20.8 | 26 | 50 |
| 3 | 5 | 26.2 | 35 | 0 |
| 4 | 5 | 22.2 | 33 | 60 |

**Hint.** Convert both timestamps to seconds.

*SQL · Tested on local Spark*

```sql
WITH d AS (
  SELECT store_id, (unix_timestamp(delivered_ts) - unix_timestamp(order_ts)) / 60 AS minutes
  FROM orders WHERE status = 'DELIVERED')
SELECT store_id, COUNT(*) AS deliveries, ROUND(AVG(minutes), 1) AS avg_min, MAX(minutes) AS max_min,
       ROUND(100 * AVG(CASE WHEN minutes <= 20 THEN 1 ELSE 0 END), 0) AS pct_within_20
FROM d GROUP BY store_id ORDER BY store_id;
```

**Why it works.** The average of 1 and 0 is a proportion. This is the shortest way to calculate a share.

**Alternative.** `timestampdiff(MINUTE, order_ts, delivered_ts)` is readable, but cuts off seconds. 20 minutes 59 seconds would count as 20.

**Performance.** No join and one shuffle. Clustering is not relevant for a full scan.

**Follow-up.** *"Is the average a good measure?"* Averages hide the bad experiences. Report the 90th or 95th percentile (problem 30).

### SQL 7. Missing and duplicate emails

**Problem.** Report data quality for `customers.email`: total rows, rows without an email, distinct emails, and emails used by more than one customer.

**Input.** `customers`

**Expected output (from an actual run)**

| total | missing | distinct_emails | shared_emails |
|---|---|---|---|
| 12 | 1 | 10 | 1 |

**Hint.** `COUNT(column)` and `COUNT(*)` are different.

*SQL · Tested on local Spark*

```sql
WITH e AS (SELECT lower(trim(email)) AS email FROM customers),
dup AS (SELECT email FROM e WHERE email IS NOT NULL GROUP BY email HAVING COUNT(*) > 1)
SELECT COUNT(*) AS total, COUNT(*) - COUNT(email) AS missing, COUNT(DISTINCT email) AS distinct_emails,
       (SELECT COUNT(*) FROM dup) AS shared_emails
FROM e;
```

**Why it works.** `COUNT(email)` and `COUNT(DISTINCT email)` ignore NULL. Normalising with `lower` and `trim` finds duplicates that look different.

**Alternative.** `GROUP BY email` puts all NULLs into one group. Without the `IS NOT NULL` filter, several missing emails would look like a duplicate.

**Performance.** `COUNT(DISTINCT)` needs a shuffle by value. For billions of rows, `approx_count_distinct` is much cheaper.

**Follow-up.** *"Are two customers with one email the same person?"* Not necessarily, families share addresses. Problem 59 looks at identity resolution.

### SQL 8. Orders by time of day

**Problem.** Count orders by part of day: morning (05–11), afternoon (12–16), evening (17–23), night (otherwise). Show also the average amount.

**Input.** `orders`

**Expected output (from an actual run)**

| part_of_day | orders | avg_amount |
|---|---|---|
| 1 morning | 14 | 189 |
| 2 afternoon | 4 | 649 |
| 3 evening | 12 | 559 |

**Hint.** `CASE` on the hour. The order of the output should follow the day, not the alphabet.

*SQL · Tested on local Spark*

```sql
WITH t AS (
  SELECT total_amount, CASE WHEN hour(order_ts) BETWEEN 5 AND 11 THEN '1 morning'
                            WHEN hour(order_ts) BETWEEN 12 AND 16 THEN '2 afternoon'
                            WHEN hour(order_ts) BETWEEN 17 AND 23 THEN '3 evening'
                            ELSE '4 night' END AS part_of_day
  FROM orders)
SELECT part_of_day, COUNT(*) AS orders, ROUND(AVG(total_amount), 0) AS avg_amount
FROM t GROUP BY part_of_day ORDER BY part_of_day;
```

**Why it works.** `hour()` returns 0 to 23. The number in the label creates the right order.

**Alternative.** Store the definition in a small dimension table with `hour` and `part_of_day`, and join it. Then all reports use the same one.

**Performance.** A function on a column in `SELECT` is free. The same function in `WHERE` can prevent file skipping (problem 57).

**Follow-up.** *"In which time zone?"* `TIMESTAMP` is shown in the session time zone. A session in UTC shifts all Indian orders by 5.5 hours, and moves breakfast into the night.

### SQL 9. Second-highest order value

**Problem.** Return the second-highest distinct order value of all orders, and the orders that have it.

**Input.** `orders`

**Expected output (from an actual run)**

| order_id | status | total_amount |
|---|---|---|
| 1021 | DELIVERED | 985.00 |

**Hint.** Ties at the top must not count as first and second.

*SQL · Tested on local Spark*

```sql
SELECT order_id, status, total_amount
FROM orders
QUALIFY DENSE_RANK() OVER (ORDER BY total_amount DESC) = 2
ORDER BY order_id;
```

**Why it works.** `DENSE_RANK` gives equal values the same rank, and does not skip numbers. `QUALIFY` filters on the result of a window function.

**Alternative.** `SELECT MAX(total_amount) FROM orders WHERE total_amount < (SELECT MAX(total_amount) FROM orders)`. It returns only the value, and it returns NULL if there is no second value.

**Performance.** A window without `PARTITION BY` sorts everything in one task. The alternative with two `MAX` calls distributes better for a large table.

**Follow-up.** *"`RANK`, `DENSE_RANK` or `ROW_NUMBER`?"* For values 10, 10, 9: `RANK` gives 1, 1, 3; `DENSE_RANK` 1, 1, 2; `ROW_NUMBER` 1, 2, 3 in an arbitrary order among equals.

### SQL 10. Riders and their managers

**Problem.** List each rider with their manager's name, and mark riders whose manager works at another store.

**Input.** `riders`

**Expected output (from an actual run)**

| rider_id | name | manager | other_store |
|---|---|---|---|
| 1 | Manoj | no manager | NULL |
| 2 | Sunil | Manoj | False |
| 3 | Farhan | Manoj | True |
| 4 | Gopal | Farhan | False |
| 5 | Harish | Manoj | True |
| 6 | Jatin | Harish | False |
| 7 | Lakshmi | Sunil | True |
| 8 | Omkar | Lakshmi | False |

**Hint.** Join the table to itself. Do not lose the person at the top.

*SQL · Tested on local Spark*

```sql
SELECT r.rider_id, r.name, COALESCE(m.name, 'no manager') AS manager,
       r.store_id <> m.store_id AS other_store
FROM riders r LEFT JOIN riders m ON m.rider_id = r.manager_id
ORDER BY r.rider_id;
```

**Why it works.** Two aliases make one table play two roles. The `LEFT JOIN` keeps Manoj, who has no manager.

**Alternative.** With `COALESCE(r.store_id <> m.store_id, false)`, the first row would show `false` instead of NULL. Decide what the reader should see.

**Performance.** Small dimension tables are broadcast. Nothing to tune.

**Follow-up.** *"Show all levels above a rider."* A self-join shows one level. Use a recursive CTE (problem 38).

### SQL 11. Successful payments by method

**Problem.** For each payment method, show the number of attempts, the success rate and the amount collected.

**Input.** `payments`

**Expected output (from an actual run)**

| method | attempts | success_pct | collected |
|---|---|---|---|
| UPI | 11 | 90.9 | 5589.00 |
| CARD | 14 | 92.9 | 3475.00 |
| COD | 7 | 100 | 1872.00 |

**Hint.** A refund was once successful. Decide how to count it, and say so.

*SQL · Tested on local Spark*

```sql
SELECT method, COUNT(*) AS attempts,
       ROUND(100 * COUNT_IF(status IN ('SUCCESS', 'REFUNDED')) / COUNT(*), 1) AS success_pct,
       SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0 END) AS collected
FROM payments GROUP BY method ORDER BY collected DESC;
```

**Why it works.** The status is a property of the attempt, so one group per method and conditional counting are enough. Refunded payments did succeed technically, but the money is no longer ours.

**Alternative.** `SUM(amount) FILTER (WHERE status = 'SUCCESS')` is shorter. It returns NULL, not 0, if nothing matches.

**Performance.** Three aggregates in one scan.

**Follow-up.** *"Does the sum match the revenue of the delivered orders?"* No. ₹10,936 was collected and ₹10,691 was delivered. The difference of ₹245 is one order that was paid twice. Problems 20 and 22 find it.

### SQL 12. Baskets with variety

**Problem.** Find orders with at least two different products *and* at least four items in total.

**Input.** `order_items`

**Expected output (from an actual run)**

| order_id | products | items |
|---|---|---|
| 1022 | 2 | 4 |
| 1023 | 2 | 4 |

**Hint.** Conditions on groups belong in `HAVING`.

*SQL · Tested on local Spark*

```sql
SELECT order_id, COUNT(DISTINCT product_id) AS products, SUM(quantity) AS items
FROM order_items
GROUP BY order_id
HAVING COUNT(DISTINCT product_id) >= 2 AND SUM(quantity) >= 4
ORDER BY order_id;
```

**Why it works.** `WHERE` filters rows before the grouping. `HAVING` filters groups after it.

**Alternative.** If `(order_id, product_id)` is unique, `COUNT(*)` gives the same result without `DISTINCT` and is cheaper.

**Performance.** `COUNT(DISTINCT)` together with other aggregates creates an extra step in the plan (`Expand` or a second aggregation). Avoid it if the key is unique.

**Follow-up.** *"How do you check that the key is unique?"* `GROUP BY order_id, product_id HAVING COUNT(*) > 1` must return nothing.

### SQL 13. All people in one contact list

**Problem.** Build one list with all people, customers and riders: name, role and start date, the five newest first.

**Input.** `customers`, `riders`

**Expected output (from an actual run)**

| name | role | since |
|---|---|---|
| Zoya Mirza | customer | 2026-11-02 |
| Uday Pillai | customer | 2026-10-20 |
| Tara Bose | customer | 2026-10-12 |
| Sana Ali | customer | 2026-10-01 |
| Rahul Das | customer | 2026-09-18 |

**Hint.** Stack two results with the same columns.

*SQL · Tested on local Spark*

```sql
SELECT name, 'customer' AS role, signup_date AS since FROM customers
UNION ALL
SELECT name, 'rider', joined_on FROM riders
ORDER BY since DESC, name
LIMIT 5;
```

**Why it works.** `UNION ALL` matches columns by position, and takes the names from the first query. `ORDER BY` and `LIMIT` apply to the whole.

**Alternative.** `UNION` removes duplicates over all columns. Here it changes nothing, but it costs a shuffle. It would also remove two different people with the same name and date.

**Performance.** Always prefer `UNION ALL`, unless you need the deduplication.

**Follow-up.** *"What if the columns are in a different order?"* The result is silently wrong if the types fit. In PySpark, use `unionByName`.

### SQL 14. Customer order history summary

**Problem.** For each customer with delivered orders: number of orders, first and last day, and days between them. Show those with three or more orders.

**Input.** `orders`

**Expected output (from an actual run)**

| customer_id | orders | first_day | last_day | span_days |
|---|---|---|---|---|
| 1 | 6 | 2026-09-02 | 2026-11-01 | 60 |
| 2 | 3 | 2026-09-02 | 2026-11-02 | 61 |
| 3 | 3 | 2026-09-05 | 2026-11-03 | 59 |
| 4 | 3 | 2026-09-07 | 2026-11-09 | 63 |
| 6 | 3 | 2026-09-15 | 2026-11-06 | 52 |

**Hint.** `MIN`, `MAX` and `datediff`.

*SQL · Tested on local Spark*

```sql
SELECT customer_id, COUNT(*) AS orders, to_date(MIN(order_ts)) AS first_day, to_date(MAX(order_ts)) AS last_day,
       datediff(MAX(order_ts), MIN(order_ts)) AS span_days
FROM orders WHERE status = 'DELIVERED'
GROUP BY customer_id HAVING COUNT(*) >= 3
ORDER BY orders DESC, customer_id;
```

**Why it works.** `datediff(end, start)` counts date boundaries, not periods of 24 hours. The argument order is end first in Spark.

**Alternative.** `max_by(order_id, order_ts)` in the same query returns the ID of the last order without a window function.

**Performance.** One aggregation. Partial aggregation on each task keeps the shuffle small.

**Follow-up.** *"How do you add the amount of the last order?"* `max_by(total_amount, order_ts)`.

### SQL 15. The NOT IN trap

**Problem.** List riders who manage nobody. First show why the obvious query returns nothing.

**Input.** `riders`

**Expected output (from an actual run)**

| wrong_count | correct_count | names |
|---|---|---|
| 0 | 3 | Gopal, Jatin, Omkar |

**Hint.** Look at the values in `manager_id`.

*SQL · Tested on local Spark*

```sql
SELECT (SELECT COUNT(*) FROM riders WHERE rider_id NOT IN (SELECT manager_id FROM riders)) AS wrong_count,
       COUNT(*) AS correct_count, array_join(sort_array(collect_list(name)), ', ') AS names
FROM riders r
WHERE NOT EXISTS (SELECT 1 FROM riders x WHERE x.manager_id = r.rider_id);
```

**Why it works.** `x NOT IN (1, 2, NULL)` means `x <> 1 AND x <> 2 AND x <> NULL`. The last part is unknown, so the whole condition is never true. `NOT EXISTS` only asks whether a matching row exists.

**Alternative.** `NOT IN (SELECT manager_id FROM riders WHERE manager_id IS NOT NULL)`, or a left anti join.

**Performance.** Spark must treat `NOT IN` with possible NULLs as a *null-aware* anti join, which can need a broadcast or a nested loop. `NOT EXISTS` becomes a normal anti join.

**Follow-up.** *"And does `IN` have the same problem?"* `IN` with NULL returns correct matches. It only never says "false" for non-matches, which makes no difference in a `WHERE` clause.

## Medium: problems 16 to 45

### SQL 16. Top two products per category

**Problem.** For each category, find the two products with the highest revenue from delivered orders. Products with equal revenue must both appear.

**Input.** `order_items`, `orders`, `products`

**Expected output (from an actual run)**

| category | name | revenue | rnk |
|---|---|---|---|
| Bakery | Eggs 12 | 384.00 | 1 |
| Bakery | Brown Bread | 330.00 | 2 |
| Beverages | Cola 2L | 665.00 | 1 |
| Dairy | Milk 1L | 1054.00 | 1 |
| Dairy | Paneer 200g | 475.00 | 2 |
| Fruit | Apples 1kg | 925.00 | 1 |
| Fruit | Bananas 1kg | 348.00 | 2 |
| Staples | Olive Oil 1L | 2670.00 | 1 |
| Staples | Rice 5kg | 2520.00 | 2 |

**Hint.** Aggregate first, then rank within the category.

*SQL · Tested on local Spark*

```sql
WITH r AS (
  SELECT p.category, p.name, SUM(i.quantity * i.unit_price) AS revenue
  FROM order_items i JOIN orders o USING (order_id) JOIN products p USING (product_id)
  WHERE o.status = 'DELIVERED' GROUP BY p.category, p.name)
SELECT category, name, revenue, RANK() OVER (PARTITION BY category ORDER BY revenue DESC) AS rnk
FROM r QUALIFY rnk <= 2
ORDER BY category, rnk, name;
```

**Why it works.** `RANK` keeps ties. A group can therefore return more than two rows, which is what the problem asks for.

**Alternative.** With `ROW_NUMBER` you always get at most two rows, but the choice among ties is arbitrary unless you add a sort key.

**Performance.** Use the price from `order_items`, which is the price at the time of the sale, and not `products.unit_price`. That is a matter of correctness, and it can also save the join if you only need the ID.

**Follow-up.** *"There are 50 million products and one category has 40 million."* Skew in the window. Spark can often reduce the rows with a group limit before the shuffle for filters such as `rnk <= 2`. Otherwise, take the top two per bucket first, then the top two overall.

### SQL 17. Running total per store

**Problem.** For the stores 3 and 4, show each day with revenue, and the running total for the store.

**Input.** `orders`

**Expected output (from an actual run)**

| store_id | day | revenue | running |
|---|---|---|---|
| 3 | 2026-09-15 | 935.00 | 935.00 |
| 3 | 2026-10-03 | 285.00 | 1220.00 |
| 3 | 2026-10-07 | 685.00 | 1905.00 |
| 3 | 2026-10-28 | 234.00 | 2139.00 |
| 3 | 2026-11-06 | 890.00 | 3029.00 |
| 4 | 2026-09-07 | 286.00 | 286.00 |
| 4 | 2026-10-05 | 120.00 | 406.00 |
| 4 | 2026-10-11 | 191.00 | 597.00 |
| 4 | 2026-11-05 | 530.00 | 1127.00 |
| 4 | 2026-11-09 | 208.00 | 1335.00 |

**Hint.** Aggregate to days, then use a window with an explicit frame.

*SQL · Tested on local Spark*

```sql
WITH d AS (
  SELECT store_id, to_date(order_ts) AS day, SUM(total_amount) AS revenue
  FROM orders WHERE status = 'DELIVERED' AND store_id IN (3, 4) GROUP BY store_id, to_date(order_ts))
SELECT store_id, day, revenue,
       SUM(revenue) OVER (PARTITION BY store_id ORDER BY day ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
FROM d ORDER BY store_id, day;
```

**Why it works.** The frame says "from the first row up to this row".

**Alternative.** Without a frame, the default is `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`. It treats rows with an equal sort value as one group, so ties get the same total. With one row per day, both give the same result.

**Performance.** `ROWS` is cheaper than `RANGE`. Each store is sorted within one task, so a store with a billion rows would be a problem. Pre-aggregating to days solves this.

**Follow-up.** *"The running total should restart each month."* Add `date_trunc('MONTH', day)` to `PARTITION BY`.

### SQL 18. Seven-day moving average

**Problem.** For 1 to 10 November, show daily revenue of all stores and the average of the last seven calendar days, including days without sales.

**Input.** `orders`

**Expected output (from an actual run)**

| day | revenue | avg_7d |
|---|---|---|
| 2026-11-01 | 220.00 | 64.9 |
| 2026-11-02 | 516.00 | 138.6 |
| 2026-11-03 | 370.00 | 191.4 |
| 2026-11-04 | 0.00 | 158.0 |
| 2026-11-05 | 530.00 | 233.7 |
| 2026-11-06 | 890.00 | 360.9 |
| 2026-11-07 | 0.00 | 360.9 |
| 2026-11-08 | 0.00 | 329.4 |
| 2026-11-09 | 208.00 | 285.4 |
| 2026-11-10 | 0.00 | 232.6 |

**Hint.** Missing days must exist as rows with 0. Otherwise "seven rows" is not "seven days".

*SQL · Tested on local Spark*

```sql
WITH cal AS (SELECT explode(sequence(DATE'2026-10-26', DATE'2026-11-10')) AS day),
rev AS (SELECT to_date(order_ts) AS day, SUM(total_amount) AS revenue FROM orders WHERE status = 'DELIVERED' GROUP BY 1),
d AS (SELECT cal.day, COALESCE(rev.revenue, 0) AS revenue FROM cal LEFT JOIN rev USING (day))
SELECT day, revenue, ROUND(AVG(revenue) OVER (ORDER BY day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 1) AS avg_7d
FROM d QUALIFY day >= DATE'2026-11-01' ORDER BY day;
```

**Why it works.** The calendar starts six days before the first result day, so the first average is already complete. `QUALIFY` filters after the window has seen all rows. A `WHERE` would remove the history first.

**Alternative.** `RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW` works on dates and tolerates gaps, but `AVG` would then divide by the number of rows that exist. Use `SUM(...) / 7`.

**Performance.** 16 rows. In production, a calendar table is better than `sequence`, because it also holds holidays.

**Follow-up.** *"What about days before the shop opened?"* They should not count as zero. Start the calendar at `opened_on` for each store.

### SQL 19. Month-over-month growth

**Problem.** Revenue per month with change to the previous month in percent. Mark November as incomplete.

**Input.** `orders`

**Expected output (from an actual run)**

| month | revenue | prev | growth_pct | incomplete |
|---|---|---|---|---|
| 2026-09 | 4155.00 | NULL | NULL | False |
| 2026-10 | 3802.00 | 4155.00 | -8.5 | False |
| 2026-11 | 2734.00 | 3802.00 | -28.1 | True |

**Hint.** `LAG` over months. Which month is not finished on 10 November?

*SQL · Tested on local Spark*

```sql
WITH m AS (
  SELECT date_trunc('MONTH', order_ts) AS month, SUM(total_amount) AS revenue
  FROM orders WHERE status = 'DELIVERED' GROUP BY 1)
SELECT date_format(month, 'yyyy-MM') AS month, revenue,
       LAG(revenue) OVER (ORDER BY month) AS prev,
       ROUND(100 * (revenue / LAG(revenue) OVER (ORDER BY month) - 1), 1) AS growth_pct,
       month = date_trunc('MONTH', DATE'2026-11-10') AS incomplete
FROM m ORDER BY month;
```

**Why it works.** `LAG` returns the value of the previous row, and NULL for the first.

**Alternative.** Join the month to `add_months(month, -1)`. This is safer if a month can be missing: `LAG` takes the previous *row*, which may be two months ago.

**Performance.** One aggregation to a few rows, then a trivial window.

**Follow-up.** *"Is the November drop real?"* No, only ten days exist. Compare the first ten days of each month (problem 41).

### SQL 20. Remove duplicate payments

**Problem.** An order must have at most one successful payment. Return the payments to keep: the earliest success per order. Show only orders where something was removed, with the removed ID.

**Input.** `payments`

**Expected output (from an actual run)**

| order_id | keep_id | duplicate_ids | to_refund |
|---|---|---|---|
| 1012 | 5013 | [5032] | 245.00 |

**Hint.** Number the rows inside each order. Think about a tie in time.

*SQL · Tested on local Spark*

```sql
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY paid_ts, payment_id) AS rn,
         COUNT(*) OVER (PARTITION BY order_id) AS n
  FROM payments WHERE status = 'SUCCESS')
SELECT order_id, MAX(CASE WHEN rn = 1 THEN payment_id END) AS keep_id,
       collect_list(CASE WHEN rn > 1 THEN payment_id END) AS duplicate_ids,
       SUM(CASE WHEN rn > 1 THEN amount ELSE 0 END) AS to_refund
FROM ranked WHERE n > 1 GROUP BY order_id;
```

**Why it works.** `payment_id` as a second sort key makes the choice deterministic. `collect_list` ignores NULL, so only duplicates appear.

**Alternative.** `QUALIFY ROW_NUMBER() OVER (...) = 1` returns the clean table in one line. `dropDuplicates` in PySpark keeps an arbitrary row, so it is not suitable here.

**Performance.** One shuffle by `order_id`. For a repeated load, deduplicate only new data against a recent window instead of the entire history.

**Follow-up.** *"Is it a technical duplicate or did the customer pay twice?"* Different methods (CARD and UPI) one minute apart suggest a real second payment. Refund it; do not delete the record.

### SQL 21. Orders whose total is wrong

**Problem.** Find orders whose `total_amount` differs from the sum of their items.

**Input.** `orders`, `order_items`

**Expected output (from an actual run)**

| order_id | total_amount | items_total | diff |
|---|---|---|---|
| 1019 | 535.00 | 515.00 | 20.00 |

**Hint.** Bring both sides to the same grain before you compare.

*SQL · Tested on local Spark*

```sql
WITH items AS (SELECT order_id, SUM(quantity * unit_price) AS items_total FROM order_items GROUP BY order_id)
SELECT o.order_id, o.total_amount, i.items_total, o.total_amount - i.items_total AS diff
FROM orders o LEFT JOIN items i USING (order_id)
WHERE NOT (o.total_amount <=> i.items_total);
```

**Why it works.** The aggregation happens before the join, so each order occurs once. The null-safe comparison `<=>` also reports orders that have no items at all. With `<>`, these would disappear silently.

**Alternative.** `IS DISTINCT FROM` is the standard form of a null-safe "not equal".

**Performance.** Joining first and grouping later would work too, but it moves more data.

**Follow-up.** *"Which side is right?"* The query cannot know. A difference of 20 may be a delivery fee that is missing in the item table. Ask the owner, then add an expectation.

### SQL 22. Reconcile orders and payments

**Problem.** Classify each order: `ok`, `not paid`, `paid twice`, `refunded`, `should be refunded` (cancelled, but money kept). Count per class, with example IDs.

**Input.** `orders`, `payments`

**Expected output (from an actual run)**

| result | orders | examples |
|---|---|---|
| ok | 25 | [1001, 1002, 1003] |
| refunded | 3 | [1007, 1016, 1028] |
| not paid | 1 | [1030] |
| paid twice | 1 | [1012] |

**Hint.** One row per order from payments, then a full view with `CASE`.

*SQL · Tested on local Spark*

```sql
WITH p AS (
  SELECT order_id, COUNT_IF(status = 'SUCCESS') AS paid, COUNT_IF(status = 'REFUNDED') AS refunded
  FROM payments GROUP BY order_id),
c AS (
  SELECT COALESCE(o.order_id, p.order_id) AS order_id,
         CASE WHEN o.order_id IS NULL THEN 'payment without order'
              WHEN o.status = 'CANCELLED' AND COALESCE(p.paid, 0) > 0 THEN 'should be refunded'
              WHEN o.status = 'CANCELLED' THEN 'refunded'
              WHEN COALESCE(p.paid, 0) = 0 THEN 'not paid'
              WHEN p.paid > 1 THEN 'paid twice' ELSE 'ok' END AS result
  FROM orders o FULL OUTER JOIN p ON p.order_id = o.order_id)
SELECT result, COUNT(*) AS orders, slice(sort_array(collect_list(order_id)), 1, 3) AS examples
FROM c GROUP BY result ORDER BY orders DESC;
```

**Why it works.** The `FULL OUTER JOIN` shows problems on both sides. The order of the `CASE` branches matters, because the first match wins.

**Alternative.** Two anti joins plus one inner join, combined with `UNION ALL`. More code, but each part can be tested alone.

**Performance.** Both sides are aggregated by the join key first. In a daily job, limit both sides to the last few days, plus open cases.

**Follow-up.** *"Order 1030 is not paid. Is this an error?"* It was placed a moment ago. Add a rule: report only if older than 30 minutes.

### SQL 23. Monthly cohort retention

**Problem.** Group customers by the month of their first delivered order. For each cohort, show the size and how many were active in month 0, 1 and 2 after the first.

**Input.** `orders`

**Expected output (from an actual run)**

| cohort | customers | month_1 | month_2 |
|---|---|---|---|
| 2026-09 | 6 | 5 | 5 |
| 2026-10 | 4 | 1 | NULL |

**Hint.** First month per customer, then the distance in months for each activity.

*SQL · Tested on local Spark*

```sql
WITH act AS (SELECT DISTINCT customer_id, date_trunc('MONTH', order_ts) AS month FROM orders WHERE status = 'DELIVERED'),
co AS (SELECT customer_id, month, MIN(month) OVER (PARTITION BY customer_id) AS cohort FROM act),
x AS (SELECT cohort, customer_id, CAST(months_between(month, cohort) AS INT) AS m FROM co)
SELECT date_format(cohort, 'yyyy-MM') AS cohort, COUNT_IF(m = 0) AS customers,
       CASE WHEN add_months(cohort, 1) <= DATE'2026-11-10' THEN COUNT_IF(m = 1) END AS month_1,
       CASE WHEN add_months(cohort, 2) <= DATE'2026-11-10' THEN COUNT_IF(m = 2) END AS month_2
FROM x GROUP BY cohort ORDER BY cohort;
```

**Why it works.** After `DISTINCT`, each customer has one row per month, so counting rows is counting customers. A NULL for months that lie in the future is honest. A zero would look like lost customers.

**Alternative.** Return the long form (`cohort, m, customers`) and let the BI tool pivot. That is more flexible if the number of months grows.

**Performance.** `MIN(...) OVER` avoids a self-join. Store the first order month in a customer table if you need it often, because it never changes.

**Follow-up.** *"The November column counts only ten days."* Mark it as incomplete, or use "active within 30 days after the first order" for each customer.

### SQL 24. Funnel by customer

**Problem.** On 10 November, how many customers reached each step in the right order: open, search, add to cart, purchase? A step counts only if it follows the previous one.

**Input.** `app_events`

**Expected output (from an actual run)**

| opened | searched | added | purchased | conversion_pct |
|---|---|---|---|---|
| 5 | 3 | 2 | 2 | 40 |

**Hint.** Take the first time of each step *after* the previous step.

*SQL · Tested on local Spark*

```sql
WITH e AS (SELECT customer_id, event_type, event_ts FROM app_events WHERE to_date(event_ts) = DATE'2026-11-10'),
s1 AS (SELECT customer_id, MIN(event_ts) AS t1 FROM e WHERE event_type = 'app_open' GROUP BY customer_id),
s2 AS (SELECT s1.customer_id, t1, MIN(event_ts) AS t2 FROM s1 LEFT JOIN e
       ON e.customer_id = s1.customer_id AND event_type = 'search' AND event_ts > t1 GROUP BY 1, 2),
s3 AS (SELECT s2.customer_id, t1, t2, MIN(event_ts) AS t3 FROM s2 LEFT JOIN e
       ON e.customer_id = s2.customer_id AND event_type = 'add_to_cart' AND event_ts > t2 GROUP BY 1, 2, 3),
s4 AS (SELECT s3.customer_id, t1, t2, t3, MIN(event_ts) AS t4 FROM s3 LEFT JOIN e
       ON e.customer_id = s3.customer_id AND event_type = 'purchase' AND event_ts > t3 GROUP BY 1, 2, 3, 4)
SELECT COUNT(t1) AS opened, COUNT(t2) AS searched, COUNT(t3) AS added, COUNT(t4) AS purchased,
       ROUND(100 * COUNT(t4) / COUNT(t1), 1) AS conversion_pct
FROM s4;
```

**Why it works.** Each step depends on the time of the previous one. If `t2` is NULL, the comparison `event_ts > t2` is never true, so later steps also stay NULL.

**Alternative.** `COUNT(DISTINCT CASE WHEN event_type = 'search' THEN customer_id END)` per step is a simple "loose" funnel without order. Customer 3 added to cart without searching. The loose funnel would count this.

**Performance.** Three self-joins on a filtered day are fine. For billions of events, a single pass with window functions or a pandas function per customer is cheaper.

**Follow-up.** *"Is customer 3 lost?"* No, there is another path (a repeat purchase from the home page). Funnels should allow alternative routes, or they mislead the product team. Customer 6 shows another limit: the search came at 00:05 the next day, so a filter on one date cuts the visit in half.

### SQL 25. Session length and result

**Problem.** Build sessions with a gap of more than 20 minutes. Compare sessions that ended with a purchase to the others: number, average events and average length in minutes.

**Input.** `app_events`

**Expected output (from an actual run)**

| bought | sessions | avg_events | avg_minutes |
|---|---|---|---|
| True | 2 | 4 | 10.5 |
| False | 5 | 1.8 | 7.8 |

**Hint.** Flag the start of a session, sum the flags, aggregate twice.

*SQL · Tested on local Spark*

```sql
WITH d AS (SELECT DISTINCT customer_id, event_ts, event_type FROM app_events),
f AS (SELECT *, CASE WHEN event_ts <= LAG(event_ts) OVER (PARTITION BY customer_id ORDER BY event_ts) + INTERVAL 20 MINUTES
                     THEN 0 ELSE 1 END AS is_new FROM d),
s AS (SELECT *, SUM(is_new) OVER (PARTITION BY customer_id ORDER BY event_ts ROWS UNBOUNDED PRECEDING) AS sid FROM f),
a AS (SELECT customer_id, sid, COUNT(*) AS events, bool_or(event_type = 'purchase') AS bought,
             (unix_timestamp(MAX(event_ts)) - unix_timestamp(MIN(event_ts))) / 60 AS minutes FROM s GROUP BY 1, 2)
SELECT bought, COUNT(*) AS sessions, ROUND(AVG(events), 1) AS avg_events, ROUND(AVG(minutes), 1) AS avg_minutes
FROM a GROUP BY bought ORDER BY bought DESC;
```

**Why it works.** The first event has no predecessor. `LAG` returns NULL, the condition is not true, and `ELSE 1` starts a session. `DISTINCT` removes the event that was sent twice.

**Alternative.** `session_window(event_ts, '20 minutes')` as a grouping expression does the same in one step, in batch and in streaming. Check the behaviour at exactly 20 minutes: customer 1's second visit has a gap of precisely that length.

**Performance.** Two windows with the same partition and order need only one sort.

**Follow-up.** *"A session has one event. How long was it?"* Zero minutes by this method, which is an underestimate. Report the share of single-event sessions too.

### SQL 26. Missing inventory snapshots

**Problem.** Each store and product that appears in `inventory` should have a snapshot for every day from 1 to 4 November. Find the missing ones.

**Input.** `inventory`

**Expected output (from an actual run)**

| store_id | product_id | day |
|---|---|---|
| 2 | 101 | 2026-11-03 |

**Hint.** Generate what should exist, then subtract what does.

*SQL · Tested on local Spark*

```sql
WITH expected AS (
  SELECT k.store_id, k.product_id, d.day
  FROM (SELECT DISTINCT store_id, product_id FROM inventory) k
  CROSS JOIN (SELECT explode(sequence(DATE'2026-11-01', DATE'2026-11-04')) AS day) d)
SELECT e.* FROM expected e
LEFT ANTI JOIN inventory i ON i.store_id = e.store_id AND i.product_id = e.product_id AND i.snapshot_date = e.day;
```

**Why it works.** You cannot select rows that do not exist. The cross join creates the complete grid.

**Alternative.** `LEAD(snapshot_date) OVER (...)` finds a jump of more than one day. It misses gaps at the beginning and the end of the period.

**Performance.** A deliberate cross join is fine if one side is a short list of days. Check the size: keys × days.

**Follow-up.** *"How would you fill the gap?"* Carry the last known value forward with `last_value(qty, true) OVER (...)`, and flag the row as estimated.

### SQL 27. Days of low stock in a row

**Problem.** Find periods in which a product had 5 units or fewer on consecutive snapshot days. Show start, end and length for periods of at least two days.

**Input.** `inventory`

**Expected output (from an actual run)**

| store_id | product_id | from_day | to_day | days |
|---|---|---|---|---|
| 1 | 107 | 2026-11-02 | 2026-11-04 | 3 |
| 2 | 108 | 2026-11-03 | 2026-11-04 | 2 |
| 3 | 110 | 2026-11-01 | 2026-11-04 | 4 |
| 4 | 109 | 2026-11-03 | 2026-11-04 | 2 |

**Hint.** Date minus row number is constant within a run of consecutive days.

*SQL · Tested on local Spark*

```sql
WITH low AS (
  SELECT store_id, product_id, snapshot_date,
         date_sub(snapshot_date, CAST(ROW_NUMBER() OVER (PARTITION BY store_id, product_id ORDER BY snapshot_date) AS INT)) AS grp
  FROM inventory WHERE qty_on_hand <= 5)
SELECT store_id, product_id, MIN(snapshot_date) AS from_day, MAX(snapshot_date) AS to_day, COUNT(*) AS days
FROM low GROUP BY store_id, product_id, grp HAVING COUNT(*) >= 2
ORDER BY store_id, product_id;
```

**Why it works.** Both the date and the row number increase by one each day. After a gap, the date jumps and the difference changes, which starts a new group.

**Alternative.** `LAG` with a flag and a running sum, as for sessions. It is more flexible, for example if weekends should not interrupt a run.

**Performance.** One sort per product. The filter comes first and reduces the rows.

**Follow-up.** *"Order 1025 sold apples on 3 November. How is this visible?"* The stock fell from 4 to 2 between 2 and 3 November. Problem 54 calculates the implied sales.

### SQL 28. Pivot revenue by zone and month

**Problem.** Show revenue with one row per zone and one column per month, September to November.

**Input.** `orders`, `stores`

**Expected output (from an actual run)**

| zone | sep | oct | nov |
|---|---|---|---|
| North | 935.00 | 1204.00 | 890.00 |
| South | 1062.00 | 1947.00 | 1328.00 |
| West | 2158.00 | 651.00 | 516.00 |

**Hint.** `PIVOT` groups by every column that you do not mention. Select only what you need first.

*SQL · Tested on local Spark*

```sql
SELECT * FROM (
  SELECT s.zone, date_format(o.order_ts, 'MMM') AS month, o.total_amount
  FROM orders o JOIN stores s USING (store_id) WHERE o.status = 'DELIVERED')
PIVOT (SUM(total_amount) FOR month IN ('Sep' AS sep, 'Oct' AS oct, 'Nov' AS nov))
ORDER BY zone;
```

**Why it works.** The subquery leaves exactly three columns: the row key, the column key and the value.

**Alternative.** `SUM(CASE WHEN month = 'Sep' THEN total_amount END) AS sep` works in every database, and it allows different calculations per column.

**Performance.** Give the list of values. Without it, PySpark's `pivot()` runs an additional job to find them.

**Follow-up.** *"What if a new month arrives?"* SQL needs fixed columns. Keep data in the long form, and pivot in the BI tool.

### SQL 29. Turn columns into rows

**Problem.** A supplier sends stock as one row per product with a column per store. Convert it to one row per store and product, and skip empty values.

**Input.** Defined in the query

**Expected output (from an actual run)**

| product | store | qty |
|---|---|---|
| Milk 1L | store 1 | 40 |
| Milk 1L | store 2 | 30 |
| Rice 5kg | store 2 | 12 |
| Rice 5kg | store 3 | 7 |

**Hint.** `UNPIVOT`, or `stack`.

*SQL · Tested on local Spark*

```sql
WITH sheet AS (SELECT * FROM VALUES ('Milk 1L', 40, 30, NULL), ('Rice 5kg', NULL, 12, 7) AS t(product, s1, s2, s3))
SELECT product, store, qty
FROM sheet UNPIVOT EXCLUDE NULLS (qty FOR store IN (s1 AS `store 1`, s2 AS `store 2`, s3 AS `store 3`))
ORDER BY product, store;
```

**Why it works.** Each named column becomes one row. `EXCLUDE NULLS` is the default; writing it makes the decision visible.

**Alternative.** `SELECT product, stack(3, 'store 1', s1, 'store 2', s2, 'store 3', s3) AS (store, qty)`, or three queries with `UNION ALL`, which reads the source three times.

**Performance.** `UNPIVOT` reads the table once and creates several rows for each input row. There is no shuffle.

**Follow-up.** *"NULL and 0 are different. Which one means out of stock?"* Zero. NULL means "not reported". Losing this difference causes wrong reorders.

### SQL 30. Median and 90th percentile

**Problem.** For each zone: median and 90th percentile of delivery minutes, exact and approximate.

**Input.** `orders`, `stores`

**Expected output (from an actual run)**

| zone | n | median | p90 | p90_approx |
|---|---|---|---|---|
| North | 5 | 25 | 31.8 | 35 |
| South | 15 | 16 | 30.2 | 31 |
| West | 6 | 21 | 25 | 26 |

**Hint.** Two functions with similar names behave differently.

*SQL · Tested on local Spark*

```sql
WITH d AS (
  SELECT s.zone, (unix_timestamp(delivered_ts) - unix_timestamp(order_ts)) / 60 AS m
  FROM orders o JOIN stores s USING (store_id) WHERE o.status = 'DELIVERED')
SELECT zone, COUNT(*) AS n, percentile(m, 0.5) AS median, ROUND(percentile(m, 0.9), 1) AS p90,
       approx_percentile(m, 0.9) AS p90_approx
FROM d GROUP BY zone ORDER BY zone;
```

**Why it works.** `percentile` interpolates between values, so it can return a number that no delivery had. `approx_percentile` returns a real value from the data within an error limit.

**Alternative.** `PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY m)` is standard syntax, with `PERCENTILE_DISC` as the version without interpolation.

**Performance.** The exact function keeps all distinct values per group in memory. Use the approximate function for large groups.

**Follow-up.** *"Can you average the 90th percentiles of the stores?"* No. Percentiles cannot be combined. Store sketches, or recalculate from the details.

### SQL 31. Favourite category per customer

**Problem.** For each customer, find the category with the most items bought. In a tie, take the one with the higher spend.

**Input.** `orders`, `order_items`, `products`

**Expected output (from an actual run)**

| customer_id | category | items | spend |
|---|---|---|---|
| 1 | Dairy | 16 | 950.00 |
| 2 | Staples | 3 | 1105.00 |
| 3 | Fruit | 5 | 671.00 |
| 4 | Beverages | 3 | 285.00 |
| 5 | Staples | 1 | 890.00 |
| 6 | Staples | 5 | 2415.00 |
| 7 | Staples | 2 | 1310.00 |
| 8 | Beverages | 3 | 285.00 |
| 9 | Dairy | 3 | 191.00 |
| 10 | Fruit | 2 | 116.00 |

**Hint.** Aggregate to customer and category, then keep one row.

*SQL · Tested on local Spark*

```sql
WITH c AS (
  SELECT o.customer_id, p.category, SUM(i.quantity) AS items, SUM(i.quantity * i.unit_price) AS spend
  FROM orders o JOIN order_items i USING (order_id) JOIN products p USING (product_id)
  WHERE o.status = 'DELIVERED' GROUP BY o.customer_id, p.category)
SELECT customer_id, category, items, spend FROM c
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY items DESC, spend DESC, category) = 1
ORDER BY customer_id;
```

**Why it works.** The third sort key, `category`, makes the result the same on every run, even if items and spend are equal.

**Alternative.** `max_by(category, struct(items, spend))` in a normal aggregation avoids the window. Structs compare field by field.

**Performance.** `max_by` needs only one row per group in memory and has partial aggregation. It is often faster than a sort.

**Follow-up.** *"Is `mode()` enough?"* `mode(category)` counts rows, not quantities, and picks arbitrarily among ties.

### SQL 32. Products bought together

**Problem.** Which pairs of products occur in the same delivered order most often? Show pairs with at least two orders.

**Input.** `order_items`, `orders`

**Expected output (from an actual run)**

| product_a | product_b | orders |
|---|---|---|
| Brown Bread | Milk 1L | 3 |
| Atta 5kg | Rice 5kg | 2 |
| Curd 500g | Milk 1L | 2 |
| Eggs 12 | Milk 1L | 2 |

**Hint.** Self-join on the order. Avoid (A, B) together with (B, A).

*SQL · Tested on local Spark*

```sql
WITH i AS (SELECT DISTINCT i.order_id, p.name FROM order_items i JOIN orders o USING (order_id) JOIN products p USING (product_id)
           WHERE o.status = 'DELIVERED')
SELECT a.name AS product_a, b.name AS product_b, COUNT(*) AS orders
FROM i a JOIN i b ON a.order_id = b.order_id AND a.name < b.name
GROUP BY a.name, b.name HAVING COUNT(*) >= 2
ORDER BY orders DESC, product_a, product_b;
```

**Why it works.** `a.name < b.name` removes pairs of a product with itself, and keeps each pair in one order only.

**Alternative.** Collect a sorted array per order, and create the combinations with `transform` and `explode`. This avoids the self-join.

**Performance.** The number of pairs grows with the square of the basket size. One order with 5,000 lines creates 12 million pairs. Remove or limit such orders first.

**Follow-up.** *"Is a frequent pair a real relation?"* Milk is in many baskets. Compare with the expected frequency: `lift = P(A and B) / (P(A) × P(B))`.

### SQL 33. Longest break between orders

**Problem.** For each customer with at least two delivered orders: the longest gap in days, and between which orders it occurred.

**Input.** `orders`

**Expected output (from an actual run)**

| customer_id | longest_gap | between_orders |
|---|---|---|
| 2 | 43 | 1009 -> 1024 |
| 4 | 35 | 1014 -> 1029 |
| 3 | 32 | 1012 -> 1025 |
| 6 | 30 | 1015 -> 1027 |
| 1 | 27 | 1006 -> 1011 |
| 8 | 25 | 1013 -> 1022 |
| 9 | 25 | 1017 -> 1026 |
| 7 | 23 | 1010 -> 1019 |

**Hint.** Calculate all gaps, then keep the largest.

*SQL · Tested on local Spark*

```sql
WITH g AS (
  SELECT customer_id, order_id, LAG(order_id) OVER w AS prev_order,
         datediff(order_ts, LAG(order_ts) OVER w) AS gap
  FROM orders WHERE status = 'DELIVERED'
  WINDOW w AS (PARTITION BY customer_id ORDER BY order_ts))
SELECT customer_id, MAX(gap) AS longest_gap, max_by(concat(prev_order, ' -> ', order_id), gap) AS between_orders
FROM g WHERE gap IS NOT NULL
GROUP BY customer_id ORDER BY longest_gap DESC, customer_id;
```

**Why it works.** The named window `w` is used twice, so the definition stands in one place. The first order of each customer has no gap and is removed.

**Alternative.** `QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY gap DESC) = 1`.

**Performance.** One shuffle and one sort by customer. The aggregation reuses the same distribution.

**Follow-up.** *"Order IDs are not in time order for customer 1."* Correct: 1006 is before 1004 and 1005 in time. Never use an ID as a clock.

### SQL 34. Which products make 80% of revenue?

**Problem.** Sort products by revenue, show the cumulative share, and classify: A up to 80%, B up to 95%, C the rest.

**Input.** `order_items`, `orders`, `products`

**Expected output (from an actual run)**

| name | revenue | cum_pct | class |
|---|---|---|---|
| Olive Oil 1L | 2670.00 | 25.0 | A |
| Rice 5kg | 2520.00 | 48.6 | A |
| Atta 5kg | 1060.00 | 58.6 | A |
| Milk 1L | 1054.00 | 68.4 | A |
| Apples 1kg | 925.00 | 77.1 | A |
| Cola 2L | 665.00 | 83.3 | A |
| Paneer 200g | 475.00 | 87.8 | B |
| Eggs 12 | 384.00 | 91.4 | B |
| Bananas 1kg | 348.00 | 94.7 | B |
| Brown Bread | 330.00 | 97.8 | B |
| Curd 500g | 240.00 | 100.0 | C |

**Hint.** Running total divided by total. A product belongs to A if the share *before* it is under 80%.

*SQL · Tested on local Spark*

```sql
WITH r AS (
  SELECT p.name, SUM(i.quantity * i.unit_price) AS revenue
  FROM order_items i JOIN orders o USING (order_id) JOIN products p USING (product_id)
  WHERE o.status = 'DELIVERED' GROUP BY p.name),
c AS (SELECT name, revenue, SUM(revenue) OVER (ORDER BY revenue DESC, name ROWS UNBOUNDED PRECEDING) AS cum, SUM(revenue) OVER () AS total FROM r)
SELECT name, revenue, ROUND(100 * cum / total, 1) AS cum_pct,
       CASE WHEN (cum - revenue) / total < 0.80 THEN 'A' WHEN (cum - revenue) / total < 0.95 THEN 'B' ELSE 'C' END AS class
FROM c ORDER BY cum;
```

**Why it works.** The comparison uses the share before the product. Otherwise the product that crosses the 80% line would land in class B, and a single product with 85% of revenue would never be class A.

**Alternative.** `cume_dist()` is not suitable: it counts rows, not revenue.

**Performance.** Global sort in one task. With a few thousand products, that is no problem.

**Follow-up.** *"What do you do with this?"* Stock checks for A daily, for C monthly. The result should change a decision.

### SQL 35. Search words without a purchase

**Problem.** From the JSON payload, find search terms and whether the customer bought something within the next 30 minutes.

**Input.** `app_events`

**Expected output (from an actual run)**

| customer_id | term | results | bought |
|---|---|---|---|
| 1 | milk | 8 | True |
| 2 | rice | 5 | False |
| 1 | eggs | 3 | False |
| 4 | cola | NULL | True |
| 6 | oil | 2 | False |

**Hint.** Extract the field, then test for the existence of a later event.

*SQL · Tested on local Spark*

```sql
SELECT s.customer_id, get_json_object(s.payload, '$.query') AS term,
       CAST(get_json_object(s.payload, '$.results') AS INT) AS results,
       EXISTS (SELECT 1 FROM app_events p WHERE p.customer_id = s.customer_id AND p.event_type = 'purchase'
               AND p.event_ts > s.event_ts AND p.event_ts <= s.event_ts + INTERVAL 30 MINUTES) AS bought
FROM app_events s WHERE s.event_type = 'search'
ORDER BY s.event_ts;
```

**Why it works.** A missing field returns NULL instead of an error, as for the term "cola". `EXISTS` returns true or false, and never multiplies rows.

**Alternative.** On Databricks, store the payload as `VARIANT` and write `payload:query::string`. It avoids parsing the text for each access.

**Performance.** `get_json_object` parses the string in every call. With many fields, use `from_json` once, or `VARIANT`.

**Follow-up.** *"Is no purchase after a search a bad search?"* Look also at the number of results, and at "add to cart". A search with 0 results is the clearest signal.

### SQL 36. Arrays: items added to carts

**Problem.** Each `add_to_cart` event holds an array of items. Return the total quantity added per product, without counting the event that was sent twice.

**Input.** `app_events`, `products`

**Expected output (from an actual run)**

| name | qty_added | times_added |
|---|---|---|
| Cola 2L | 3 | 1 |
| Milk 1L | 2 | 1 |
| Paneer 200g | 2 | 1 |
| Apples 1kg | 1 | 1 |

**Hint.** Parse with a schema, explode the array, remove duplicates before.

*SQL · Tested on local Spark*

```sql
WITH e AS (
  SELECT DISTINCT customer_id, event_ts, payload FROM app_events WHERE event_type = 'add_to_cart'),
x AS (
  SELECT explode(from_json(payload, 'items ARRAY<STRUCT<product_id INT, qty INT>>').items) AS item FROM e)
SELECT p.name, SUM(x.item.qty) AS qty_added, COUNT(*) AS times_added
FROM x JOIN products p ON p.product_id = x.item.product_id
GROUP BY p.name ORDER BY qty_added DESC, p.name;
```

**Why it works.** `explode` creates one row per array element. Deduplication must come before it, because the two events have different `event_id` values but are the same action.

**Alternative.** `LATERAL VIEW explode(...)`, or `variant_explode` for `VARIANT` data.

**Performance.** Exploding increases the number of rows. Filter and select columns first.

**Follow-up.** *"What if the array is empty?"* `explode` drops the row. `explode_outer` keeps it with NULL.

### SQL 37. Last search before the cart

**Problem.** For each `add_to_cart`, find the customer's most recent search before it (attribution).

**Input.** `app_events`

**Expected output (from an actual run)**

| customer_id | event_ts | last_search |
|---|---|---|
| 1 | 2026-11-10 08:05:00 | milk |
| 3 | 2026-11-10 10:03:00 | (no search) |
| 4 | 2026-11-10 21:06:00 | cola |

**Hint.** Carry the last search forward.

*SQL · Tested on local Spark*

```sql
WITH e AS (SELECT DISTINCT customer_id, event_ts, event_type, payload FROM app_events),
c AS (SELECT *, last_value(CASE WHEN event_type = 'search' THEN get_json_object(payload, '$.query') END, true)
                  OVER (PARTITION BY customer_id ORDER BY event_ts ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS last_search
      FROM e)
SELECT customer_id, event_ts, COALESCE(last_search, '(no search)') AS last_search
FROM c WHERE event_type = 'add_to_cart' ORDER BY event_ts;
```

**Why it works.** The `CASE` leaves NULL for other events, and `last_value(..., true)` ignores NULLs. It therefore remembers the last search.

**Alternative.** Join on `customer_id` and `search.event_ts < cart.event_ts`, then keep the newest with `ROW_NUMBER`. This creates many rows for active customers.

**Performance.** The window needs one sort. The join can explode for users with thousands of events. This pattern is the general solution for "as-of" joins.

**Follow-up.** *"A search from three days ago should not count."* Also carry the time of the search, and check the distance.

### SQL 38. Everyone below a manager

**Problem.** For each rider who manages someone, count direct reports and all people below them.

**Input.** `riders`

**Expected output (from an actual run)**

| name | direct | total | levels |
|---|---|---|---|
| Manoj | 3 | 7 | 3 |
| Sunil | 1 | 2 | 2 |
| Farhan | 1 | 1 | 1 |
| Harish | 1 | 1 | 1 |
| Lakshmi | 1 | 1 | 1 |

**Hint.** Recursion: start with direct reports, then add their reports.

*SQL · Tested on local Spark*

```sql
WITH RECURSIVE below (boss, person, depth) AS (
  SELECT manager_id, rider_id, 1 FROM riders WHERE manager_id IS NOT NULL
  UNION ALL
  SELECT b.boss, r.rider_id, b.depth + 1 FROM below b JOIN riders r ON r.manager_id = b.person)
SELECT m.name, COUNT_IF(depth = 1) AS direct, COUNT(*) AS total, MAX(depth) AS levels
FROM below JOIN riders m ON m.rider_id = boss
GROUP BY m.name ORDER BY total DESC, m.name;
```

**Why it works.** The first part finds all direct pairs. Each round extends the chains by one level, until no new rows appear.

**Alternative.** For a fixed, small depth, use several self-joins. For frequent queries, store the pairs in a *closure table*.

**Performance.** Each level is one join. Deep hierarchies need many rounds, and Spark limits recursion depth by default.

**Follow-up.** *"What if A manages B and B manages A?"* The recursion does not end. Carry the path as an array, and stop if the person is already in it.

### SQL 39. Referral chains

**Problem.** For each customer who was not referred, show how many customers came directly or indirectly through them, and the revenue of this group including themselves.

**Input.** `customers`, `orders`

**Expected output (from an actual run)**

| root_customer | referred | group_revenue |
|---|---|---|
| Asha Rao | 6 | 7546.00 |
| Karan Gill | 2 | 3029.00 |
| Tara Bose | 0 | 116.00 |
| Uday Pillai | 0 | 0.00 |

**Hint.** Carry the root customer through the recursion.

*SQL · Tested on local Spark*

```sql
WITH RECURSIVE tree (root, customer_id) AS (
  SELECT customer_id, customer_id FROM customers WHERE referred_by IS NULL
  UNION ALL
  SELECT t.root, c.customer_id FROM tree t JOIN customers c ON c.referred_by = t.customer_id),
rev AS (SELECT customer_id, SUM(total_amount) AS revenue FROM orders WHERE status = 'DELIVERED' GROUP BY customer_id)
SELECT r.name AS root_customer, COUNT(*) - 1 AS referred, COALESCE(SUM(rev.revenue), 0) AS group_revenue
FROM tree t JOIN customers r ON r.customer_id = t.root LEFT JOIN rev ON rev.customer_id = t.customer_id
GROUP BY r.name ORDER BY group_revenue DESC, root_customer;
```

**Why it works.** The root value never changes on the way down. Each customer belongs to exactly one root, so the groups together give the total revenue.

**Alternative.** Walk upwards from each customer to the root. The result is the same, but it needs an extra step to keep only the last row.

**Performance.** Aggregate the revenue before the join, so that the recursion only carries IDs.

**Follow-up.** *"Did Asha bring ₹7,546?"* Not necessarily. The revenue would partly have come anyway. To measure the effect of referrals, you need an experiment.

### SQL 40. Compare two versions of a table

**Problem.** A new pipeline produced `new_items`. Show the rows that are missing and the rows that are extra, including differences in the number of duplicates.

**Input.** `order_items` as the old version; the new one is defined in the query

**Expected output (from an actual run)**

| side | order_id | product_id | quantity | unit_price |
|---|---|---|---|---|
| only in new | 1001 | 101 | 2 | 62.00 |
| only in new | 1009 | 105 | 2 | 96.00 |
| only in old | 1009 | 105 | 1 | 96.00 |
| only in old | 1029 | 104 | 1 | 55.00 |

**Hint.** `EXCEPT` removes duplicates. There is a variant that does not.

*SQL · Tested on local Spark*

```sql
WITH new_items AS (
  SELECT order_id, product_id, CASE WHEN order_id = 1009 AND product_id = 105 THEN 2 ELSE quantity END AS quantity, unit_price
  FROM order_items WHERE NOT (order_id = 1029 AND product_id = 104)
  UNION ALL SELECT 1001, 101, 2, 62.00)                       -- an accidental duplicate
SELECT 'only in old' AS side, * FROM (SELECT * FROM order_items EXCEPT ALL SELECT * FROM new_items)
UNION ALL
SELECT 'only in new', * FROM (SELECT * FROM new_items EXCEPT ALL SELECT * FROM order_items)
ORDER BY order_id, side;
```

**Why it works.** `EXCEPT ALL` treats tables as multisets. The duplicate of order 1001 appears, because the new version has one copy more.

**Alternative.** Plain `EXCEPT` would not report the duplicate. A full outer join on the key shows old and new values in one row, and is better for explaining a change.

**Performance.** Both sides are shuffled by all columns. For large tables, compare counts and hashes per day first, and examine only the days that differ.

**Follow-up.** *"Decimal and double columns?"* Comparing doubles creates false differences. Round both sides or compare with a tolerance.

### SQL 41. Same days of the previous month

**Problem.** Compare the first ten days of November with the first ten days of October and September: orders and revenue.

**Input.** `orders`

**Expected output (from an actual run)**

| month | orders_mtd | revenue_mtd | change_pct |
|---|---|---|---|
| 2026-09 | 6 | 1747.00 | NULL |
| 2026-10 | 5 | 1521.00 | -12.9 |
| 2026-11 | 6 | 2734.00 | 79.8 |

**Hint.** Filter by the day of the month, and make sure that no month is missing.

*SQL · Tested on local Spark*

```sql
SELECT date_format(order_ts, 'yyyy-MM') AS month, COUNT(*) AS orders_mtd, SUM(total_amount) AS revenue_mtd,
       ROUND(100 * (SUM(total_amount) / LAG(SUM(total_amount)) OVER (ORDER BY date_format(order_ts, 'yyyy-MM')) - 1), 1) AS change_pct
FROM orders
WHERE status = 'DELIVERED' AND day(order_ts) <= 10
GROUP BY date_format(order_ts, 'yyyy-MM') ORDER BY month;
```

**Why it works.** Each month is reduced to comparable days. The window function runs on the aggregated rows.

**Alternative.** A metric view with a month-to-date measure, so that the definition is written once.

**Performance.** `day(order_ts) <= 10` cannot use file statistics. Add an ordinary date range, for example the last 90 days, so that old files are skipped.

**Follow-up.** *"Ten days in October had other weekdays."* For weekly patterns, compare the last 28 days with the 28 days before.

### SQL 42. How many orders at the same time?

**Problem.** For each store, find the highest number of orders that were in delivery at the same time, and when it began. Use the data defined in the query.

**Input.** Defined in the query

**Expected output (from an actual run)**

| store_id | max_active | since |
|---|---|---|
| 1 | 3 | 2026-11-01 08:15:00 |
| 2 | 1 | 2026-11-01 09:00:00 |

**Hint.** Turn each interval into two events: +1 and −1.

*SQL · Tested on local Spark*

```sql
WITH d AS (SELECT * FROM VALUES
   (1, TIMESTAMP'2026-11-01 08:00:00', TIMESTAMP'2026-11-01 08:30:00'), (1, TIMESTAMP'2026-11-01 08:10:00', TIMESTAMP'2026-11-01 08:20:00'),
   (1, TIMESTAMP'2026-11-01 08:15:00', TIMESTAMP'2026-11-01 08:45:00'), (1, TIMESTAMP'2026-11-01 08:20:00', TIMESTAMP'2026-11-01 08:40:00'),
   (2, TIMESTAMP'2026-11-01 09:00:00', TIMESTAMP'2026-11-01 09:30:00'), (2, TIMESTAMP'2026-11-01 09:30:00', TIMESTAMP'2026-11-01 09:50:00')
   AS t(store_id, start_ts, end_ts)),
ev AS (SELECT store_id, start_ts AS ts, 1 AS delta FROM d UNION ALL SELECT store_id, end_ts, -1 FROM d),
run AS (SELECT store_id, ts, SUM(delta) OVER (PARTITION BY store_id ORDER BY ts, delta ROWS UNBOUNDED PRECEDING) AS active FROM ev)
SELECT store_id, active AS max_active, ts AS since FROM run
QUALIFY ROW_NUMBER() OVER (PARTITION BY store_id ORDER BY active DESC, ts) = 1 ORDER BY store_id;
```

**Why it works.** The running sum is the number of open intervals. Sorting by `delta` within the same time processes −1 before +1, so an order that ends at 08:20 does not overlap one that begins at 08:20.

**Alternative.** Join each start with all intervals that contain it, and count. This is easy to understand but quadratic.

**Performance.** 2n rows and one sort. This "sweep line" pattern scales, and the self-join does not.

**Follow-up.** *"For how long was the maximum active?"* Use `LEAD(ts)` to get the length of each state.

### SQL 43. Current state from a change feed

**Problem.** From `customer_changes`, return the current city of each customer who still exists.

**Input.** `customer_changes`

**Expected output (from an actual run)**

| customer_id | city | change_ts |
|---|---|---|
| 1 | Bengaluru | 2026-10-05 10:00:00 |
| 2 | Pune | 2026-08-20 10:00:00 |

**Hint.** The newest change is defined by the sequence, not by the order of arrival.

*SQL · Tested on local Spark*

```sql
SELECT customer_id, city, change_ts
FROM customer_changes
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY seq DESC) = 1 AND op <> 'DELETE'
ORDER BY customer_id;
```

**Why it works.** The row number is calculated over all changes, including deletes. Then deleted customers are removed. A `WHERE op <> 'DELETE'` would act *before* the window and bring customer 3 back with an old value.

**Alternative.** `max_by(struct(*), seq)` with `GROUP BY customer_id`, then filter on the operation.

**Performance.** This reads the full history on every run. In production, apply only new changes with `AUTO CDC` or `MERGE` (problem 44).

**Follow-up.** *"Two changes have the same sequence number."* Then the source does not define an order. Add a second column, such as the log position, or treat it as an error.

### SQL 44. Upsert with MERGE

**Problem.** Apply a batch of changes to a current table. Older changes must not overwrite newer ones, and deletes must be applied.

**Input.** Defined in the script (run on DuckDB; the `MERGE` is also valid on Databricks)

**Expected output (from an actual run)**

| customer_id | city | seq |
|---|---|---|
| 1 | Bengaluru | 9 |
| 2 | Pune | 6 |
| 4 | Hyderabad | 10 |

**Hint.** One row per key in the source, and a condition on the sequence.

*SQL · Tested on DuckDB*

```sql
CREATE TABLE target (customer_id INT, city VARCHAR, seq INT);
INSERT INTO target VALUES (1, 'Mysuru', 5), (2, 'Pune', 6), (3, 'Bengaluru', 3);
CREATE TABLE changes (customer_id INT, city VARCHAR, op VARCHAR, seq INT);
INSERT INTO changes VALUES (1, 'Bengaluru', 'UPDATE', 9), (1, 'Chennai', 'UPDATE', 8), (2, 'Mumbai', 'UPDATE', 4), (3, NULL, 'DELETE', 7), (4, 'Hyderabad', 'INSERT', 10);
MERGE INTO target t
USING (SELECT * FROM changes QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY seq DESC) = 1) s
ON t.customer_id = s.customer_id
WHEN MATCHED AND s.seq > t.seq AND s.op = 'DELETE' THEN DELETE
WHEN MATCHED AND s.seq > t.seq THEN UPDATE SET city = s.city, seq = s.seq
WHEN NOT MATCHED AND s.op <> 'DELETE' THEN INSERT (customer_id, city, seq) VALUES (s.customer_id, s.city, s.seq);
SELECT * FROM target ORDER BY customer_id;
```

**Why it works.** The source is reduced to one row per key. Several matches for one target row are an error in Delta. The late change for customer 2 (sequence 4) is ignored, because the target already has 6.

**Alternative.** `AUTO CDC INTO` in a Lakeflow pipeline does this declaratively, and keeps tombstones for deletes that arrive before older updates.

**Performance.** Add a condition on the clustering column to `ON`, if possible. Otherwise all files of the target must be searched for matches.

**Follow-up.** *"After the delete of customer 3, a late update with sequence 5 arrives."* It would be inserted, because no row exists. You need tombstones: mark as deleted, and remove later.

### SQL 45. Load each file only once

**Problem.** Rows from a file may be loaded again after an error. Insert only rows that do not exist yet, and show that running the statement twice changes nothing.

**Input.** Defined in the script (run on DuckDB)

**Expected output (from an actual run)**

| store_id | receipt_no | amount | source_file |
|---|---|---|---|
| 1 | 100 | 250 | a.csv |
| 1 | 101 | 90 | b.csv |
| 2 | 100 | 400 | b.csv |

**Hint.** `MERGE` without an update branch.

*SQL · Tested on DuckDB*

```sql
CREATE TABLE sales (store_id INT, receipt_no INT, amount INT, source_file VARCHAR);
INSERT INTO sales VALUES (1, 100, 250, 'a.csv');
CREATE TABLE batch (store_id INT, receipt_no INT, amount INT, source_file VARCHAR);
INSERT INTO batch VALUES (1, 100, 250, 'b.csv'), (1, 101, 90, 'b.csv'), (1, 101, 90, 'b.csv'), (2, 100, 400, 'b.csv');
MERGE INTO sales t USING (SELECT DISTINCT * FROM batch) s ON t.store_id = s.store_id AND t.receipt_no = s.receipt_no
WHEN NOT MATCHED THEN INSERT VALUES (s.store_id, s.receipt_no, s.amount, s.source_file);
MERGE INTO sales t USING (SELECT DISTINCT * FROM batch) s ON t.store_id = s.store_id AND t.receipt_no = s.receipt_no
WHEN NOT MATCHED THEN INSERT VALUES (s.store_id, s.receipt_no, s.amount, s.source_file);
SELECT * FROM sales ORDER BY store_id, receipt_no;
```

**Why it works.** The business key is store and receipt number. The number alone is not unique. The second run finds a match for each row.

**Alternative.** `COPY INTO` and Auto Loader remember loaded *files*. They do not protect against the same row in two different files. Combine both.

**Performance.** An insert-only `MERGE` uses an anti join and writes only new files. It is much cheaper than a merge with updates.

**Follow-up.** *"The receipt exists with a different amount."* This statement ignores it silently. Add a check that reports conflicting values.

## Hard: problems 46 to 60

### SQL 46. Build SCD Type 2 history from changes

**Problem.** From `customer_changes`, build history rows with `valid_from`, `valid_to` and `is_current`. Ignore changes that do not change the city, and respect deletes.

**Input.** `customer_changes`

**Expected output (from an actual run)**

| customer_id | city | valid_from | valid_to | is_current |
|---|---|---|---|---|
| 1 | Bengaluru | 2026-06-03 09:00:00 | 2026-08-15 10:00:00 | False |
| 1 | Mysuru | 2026-08-15 10:00:00 | 2026-09-20 10:00:00 | False |
| 1 | Chennai | 2026-09-20 10:00:00 | 2026-10-05 10:00:00 | False |
| 1 | Bengaluru | 2026-10-05 10:00:00 | NULL | True |
| 2 | Mumbai | 2026-06-10 09:00:00 | 2026-08-01 10:00:00 | False |
| 2 | Pune | 2026-08-01 10:00:00 | NULL | True |
| 3 | Bengaluru | 2026-07-01 09:00:00 | 2026-09-01 10:00:00 | False |

**Hint.** Remove no-op changes first. Then the end of a row is the start of the next one.

*SQL · Tested on local Spark*

```sql
WITH ordered AS (
  SELECT *, LAG(city) OVER (PARTITION BY customer_id ORDER BY seq) AS prev_city, LAG(op) OVER (PARTITION BY customer_id ORDER BY seq) AS prev_op
  FROM customer_changes),
real_changes AS (SELECT * FROM ordered WHERE prev_op IS NULL OR op = 'DELETE' OR NOT (city <=> prev_city)),
v AS (SELECT customer_id, city, op, change_ts AS valid_from,
             LEAD(change_ts) OVER (PARTITION BY customer_id ORDER BY seq) AS valid_to FROM real_changes)
SELECT customer_id, city, valid_from, valid_to, valid_to IS NULL AS is_current
FROM v WHERE op <> 'DELETE' ORDER BY customer_id, valid_from;
```

**Why it works.** The delete row stays in the data until `LEAD` has used its time as the end of the previous version. Only then is it removed. So customer 3 has a closed history and no current row. The change with sequence 6 (Pune to Pune) creates no version.

**Alternative.** `AUTO CDC ... STORED AS SCD TYPE 2` in a pipeline, with `TRACK HISTORY ON city`. It handles late data incrementally.

**Performance.** This rebuilds everything from the full history: simple, correct and good up to a moderate size. For large tables, process only keys with new changes.

**Follow-up.** *"Order by `seq` or by `change_ts`?"* By the sequence. Clocks can differ, while a sequence from the log is reliable. In this data, the arrival order is wrong, but both others agree.

### SQL 47. Join facts to the version valid at that time

**Problem.** For the delivered orders of customers 1 and 2, show the city that the customer had *at the time of the order*, next to the current city.

**Input.** `orders`, `customer_changes`

**Expected output (from an actual run)**

| order_id | customer_id | day | city_then | city_now |
|---|---|---|---|---|
| 1001 | 1 | 2026-09-02 | Mysuru | Bengaluru |
| 1003 | 1 | 2026-09-03 | Mysuru | Bengaluru |
| 1006 | 1 | 2026-09-04 | Mysuru | Bengaluru |
| 1011 | 1 | 2026-10-01 | Chennai | Bengaluru |
| 1018 | 1 | 2026-10-15 | Bengaluru | Bengaluru |
| 1023 | 1 | 2026-11-01 | Bengaluru | Bengaluru |
| 1002 | 2 | 2026-09-02 | Pune | Pune |
| 1009 | 2 | 2026-09-20 | Pune | Pune |
| 1024 | 2 | 2026-11-02 | Pune | Pune |

**Hint.** Half-open intervals: from inclusive, to exclusive.

*SQL · Tested on local Spark*

```sql
WITH hist AS (
  SELECT customer_id, city, op, change_ts AS valid_from,
         COALESCE(LEAD(change_ts) OVER (PARTITION BY customer_id ORDER BY seq), TIMESTAMP'9999-12-31') AS valid_to
  FROM customer_changes),
cur AS (SELECT customer_id, city FROM hist WHERE valid_to = TIMESTAMP'9999-12-31')
SELECT o.order_id, o.customer_id, to_date(o.order_ts) AS day, h.city AS city_then, cur.city AS city_now
FROM orders o
LEFT JOIN hist h ON h.customer_id = o.customer_id AND o.order_ts >= h.valid_from AND o.order_ts < h.valid_to AND h.op <> 'DELETE'
LEFT JOIN cur ON cur.customer_id = o.customer_id
WHERE o.customer_id IN (1, 2) AND o.status = 'DELIVERED' ORDER BY o.customer_id, o.order_ts;
```

**Why it works.** With `>=` and `<`, a moment at the border belongs to exactly one version. `BETWEEN` includes both ends and would return two rows there.

**Alternative.** Store the surrogate key of the valid version in the fact table when you load it. Then the report needs only an equality join.

**Performance.** The equality on `customer_id` lets Spark use a hash or sort-merge join, and the time condition is checked afterwards. Without an equality, a range join would be needed.

**Follow-up.** *"A change is entered later with an earlier date."* Then orders that were already assigned belong to another version. You must recalculate facts since that date, or keep two time axes (problem 55).

### SQL 48. Maintain SCD Type 2 with one MERGE

**Problem.** Apply new customer data to an existing Type 2 table: close the old version and insert the new one in a single statement.

**Input.** Defined in the script (run on DuckDB)

**Expected output (from an actual run)**

| customer_id | city | valid_from | valid_to | is_current |
|---|---|---|---|---|
| 1 | Mysuru | 2026-08-15 | 2026-09-20 | False |
| 1 | Chennai | 2026-09-20 | NULL | True |
| 2 | Pune | 2026-08-01 | NULL | True |
| 4 | Hyderabad | 2026-09-20 | NULL | True |

**Hint.** A changed customer needs two actions, so it must occur twice in the source.

*SQL · Tested on DuckDB*

```sql
CREATE TABLE dim (customer_id INT, city VARCHAR, valid_from DATE, valid_to DATE, is_current BOOLEAN);
INSERT INTO dim VALUES (1, 'Mysuru', DATE '2026-08-15', NULL, true), (2, 'Pune', DATE '2026-08-01', NULL, true);
CREATE TABLE batch (customer_id INT, city VARCHAR, change_date DATE);
INSERT INTO batch VALUES (1, 'Chennai', DATE '2026-09-20'), (2, 'Pune', DATE '2026-09-20'), (4, 'Hyderabad', DATE '2026-09-20');
MERGE INTO dim t
USING (
  SELECT customer_id AS merge_key, * FROM batch
  UNION ALL
  SELECT NULL AS merge_key, b.* FROM batch b JOIN dim d ON d.customer_id = b.customer_id AND d.is_current
  WHERE d.city IS DISTINCT FROM b.city) s
ON t.customer_id = s.merge_key AND t.is_current
WHEN MATCHED AND t.city IS DISTINCT FROM s.city THEN UPDATE SET valid_to = s.change_date, is_current = false
WHEN NOT MATCHED THEN INSERT (customer_id, city, valid_from, valid_to, is_current) VALUES (s.customer_id, s.city, s.change_date, NULL, true);
SELECT * FROM dim ORDER BY customer_id, valid_from;
```

**Why it works.** The row with the real key closes the old version. The copy with `merge_key = NULL` never matches, and is therefore inserted as the new version. Customer 2 has not changed and creates nothing. Customer 4 is new and is inserted by the first branch.

**Alternative.** Two statements, `UPDATE` then `INSERT`, in one transaction. On Databricks, multi-statement transactions need tables with catalog commits. Without a transaction, readers can see a moment in which no version is current.

**Performance.** The source query joins the target, so the target is read twice. Clustering by `customer_id` reduces the files for both.

**Follow-up.** *"The batch contains two changes for customer 1."* Then this statement fails or produces wrong history. Process changes in order of their sequence, or use `AUTO CDC`.

### SQL 49. Funnel with a time limit and drop-off

**Problem.** Count customers who completed open → add to cart → purchase, each step within 30 minutes of the previous one. Return one row per step with the drop-off in percent.

**Input.** `app_events`

**Expected output (from an actual run)**

| step | name | customers | drop_pct |
|---|---|---|---|
| 1 | open | 5 | NULL |
| 2 | add to cart | 3 | 40 |
| 3 | purchase | 2 | 33.3 |

**Hint.** Calculate the times per customer, then turn the counts into rows.

*SQL · Tested on local Spark*

```sql
WITH e AS (SELECT DISTINCT customer_id, event_type, event_ts FROM app_events),
p AS (
  SELECT a.customer_id, a.event_ts AS opened_at, MIN(c.event_ts) AS cart_at, MIN(b.event_ts) AS bought_at
  FROM e a
  LEFT JOIN e c ON c.customer_id = a.customer_id AND c.event_type = 'add_to_cart' AND c.event_ts BETWEEN a.event_ts AND a.event_ts + INTERVAL 30 MINUTES
  LEFT JOIN e b ON b.customer_id = c.customer_id AND b.event_type = 'purchase' AND b.event_ts BETWEEN c.event_ts AND c.event_ts + INTERVAL 30 MINUTES
  WHERE a.event_type = 'app_open' GROUP BY a.customer_id, a.event_ts),
u AS (SELECT customer_id, bool_or(cart_at IS NOT NULL) AS carted, bool_or(bought_at IS NOT NULL) AS bought FROM p GROUP BY customer_id),
s AS (SELECT stack(3, 1, 'open', COUNT(*), 2, 'add to cart', COUNT_IF(carted), 3, 'purchase', COUNT_IF(bought)) AS (step, name, customers) FROM u)
SELECT step, name, customers, ROUND(100 * (1 - customers / LAG(customers) OVER (ORDER BY step)), 1) AS drop_pct FROM s ORDER BY step;
```

**Why it works.** Each app opening is examined alone. A customer counts if at least one opening was successful. `stack` creates one row per step from one row with three counts.

**Alternative.** Databricks SQL has no built-in funnel function in this form, so many teams maintain a session table with step flags. All funnels then become simple counts.

**Performance.** The two self-joins are limited to 30 minutes, but the equality is only on the customer. For heavy users, reduce to sessions first.

**Follow-up.** *"Why is the drop from open to cart so high?"* 5 customers are not enough for a conclusion. Say this in the interview. It shows judgement.

### SQL 50. New, retained, reactivated, churned

**Problem.** For each month from September to November, count customers by status: *new* (first month), *retained* (also active in the previous month), *reactivated* (active before, but not in the previous month) and *churned* (active in the previous month, not in this one).

**Input.** `orders`

**Expected output (from an actual run)**

| month | new | retained | reactivated | churned |
|---|---|---|---|---|
| 2026-09 | 6 | 0 | 0 | 0 |
| 2026-10 | 4 | 5 | 0 | 1 |
| 2026-11 | 0 | 5 | 1 | 4 |

**Hint.** Churned customers have no row in the month in which they are missing. You must create it.

*SQL · Tested on local Spark*

```sql
WITH a AS (SELECT DISTINCT customer_id, date_trunc('MONTH', order_ts) AS month FROM orders WHERE status = 'DELIVERED'),
f AS (SELECT *, MIN(month) OVER (PARTITION BY customer_id) AS first_month, LAG(month) OVER (PARTITION BY customer_id ORDER BY month) AS prev,
             LEAD(month) OVER (PARTITION BY customer_id ORDER BY month) AS next FROM a),
s AS (
  SELECT month, CASE WHEN month = first_month THEN 'new' WHEN prev = add_months(month, -1) THEN 'retained' ELSE 'reactivated' END AS status FROM f
  UNION ALL
  SELECT add_months(month, 1), 'churned' FROM f WHERE (next IS NULL OR next > add_months(month, 1)) AND add_months(month, 1) <= DATE'2026-11-01')
SELECT date_format(month, 'yyyy-MM') AS month, COUNT_IF(status = 'new') AS new, COUNT_IF(status = 'retained') AS retained,
       COUNT_IF(status = 'reactivated') AS reactivated, COUNT_IF(status = 'churned') AS churned
FROM s GROUP BY month ORDER BY month;
```

**Why it works.** The second part of the union creates a row in the month *after* the last activity. Check: active customers of the previous month = retained + churned.

**Alternative.** Build a grid of customers and months, and compare each month with the previous one. This is easier to understand and to test, but it creates many rows.

**Performance.** One shuffle by customer serves all three window functions.

**Follow-up.** *"The November churn is preliminary. How do you report it?"* Use rolling 30-day periods, or show churn only for completed months.

### SQL 51. Rolling 30-day active customers

**Problem.** For 1, 5 and 9 November, count distinct customers with a delivered order in the last 30 days (including the day itself).

**Input.** `orders`

**Expected output (from an actual run)**

| day | active_30d | active_days |
|---|---|---|
| 2026-11-01 | 8 | 10 |
| 2026-11-05 | 9 | 11 |
| 2026-11-09 | 10 | 12 |

**Hint.** `COUNT(DISTINCT ...) OVER` with a moving frame is not supported in Spark.

*SQL · Tested on local Spark*

```sql
WITH d AS (SELECT explode(array(DATE'2026-11-01', DATE'2026-11-05', DATE'2026-11-09')) AS day),
a AS (SELECT DISTINCT customer_id, to_date(order_ts) AS active_day FROM orders WHERE status = 'DELIVERED')
SELECT d.day, COUNT(DISTINCT a.customer_id) AS active_30d, COUNT(*) AS active_days
FROM d JOIN a ON a.active_day BETWEEN date_sub(d.day, 29) AND d.day
GROUP BY d.day ORDER BY d.day;
```

**Why it works.** Each activity is assigned to every report day whose period contains it. Then an ordinary distinct count is possible.

**Alternative.** `size(collect_set(customer_id) OVER (ORDER BY … RANGE BETWEEN INTERVAL 29 DAYS PRECEDING AND CURRENT ROW))` works for small groups, because it keeps every ID in memory.

**Performance.** Each activity is multiplied by up to 30. For large data, store one HyperLogLog sketch per day (`hll_sketch_agg`) and combine 30 of them (`hll_union_agg`). The result is approximate, with constant memory.

**Follow-up.** *"Can you add up the daily numbers of active customers?"* No. A customer who is active on ten days would count ten times. Distinct counts are not additive.

### SQL 52. Longest streak of rising order values

**Problem.** For each customer, find the longest run of consecutive delivered orders in which each amount is higher than the one before. Show runs of at least two orders.

**Input.** `orders`

**Expected output (from an actual run)**

| customer_id | len | from_amount | to_amount |
|---|---|---|---|
| 1 | 4 | 124.00 | 220.00 |
| 2 | 2 | 213.00 | 516.00 |
| 3 | 2 | 245.00 | 370.00 |
| 4 | 2 | 120.00 | 208.00 |
| 6 | 2 | 685.00 | 890.00 |
| 9 | 2 | 191.00 | 530.00 |

**Hint.** A new run starts when the amount does *not* increase.

*SQL · Tested on local Spark*

```sql
WITH f AS (
  SELECT customer_id, order_id, order_ts, total_amount,
         CASE WHEN total_amount > LAG(total_amount) OVER (PARTITION BY customer_id ORDER BY order_ts) THEN 0 ELSE 1 END AS starts
  FROM orders WHERE status = 'DELIVERED'),
g AS (SELECT *, SUM(starts) OVER (PARTITION BY customer_id ORDER BY order_ts ROWS UNBOUNDED PRECEDING) AS run FROM f),
r AS (SELECT customer_id, run, COUNT(*) AS len, MIN(total_amount) AS from_amount, MAX(total_amount) AS to_amount FROM g GROUP BY customer_id, run)
SELECT customer_id, len, from_amount, to_amount FROM r WHERE len >= 2
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY len DESC, run DESC) = 1 ORDER BY len DESC, customer_id;
```

**Why it works.** The same pattern as sessions and islands: a flag for the start, a running sum as group number, then an aggregation. Only the condition changes.

**Alternative.** `MATCH_RECOGNIZE` in other databases describes such patterns directly. Check whether your SQL dialect supports it before you rely on it.

**Performance.** Flag and running sum use the same sort order, so only one sort is needed.

**Follow-up.** *"What about equal amounts?"* Here they end the run. With `>=` they would continue it. Ask.

### SQL 53. Merge overlapping intervals

**Problem.** Rider shifts were recorded several times and overlap. Combine overlapping or touching intervals per rider and calculate the working time.

**Input.** Defined in the query

**Expected output (from an actual run)**

| rider_id | start_h | end_h | hours | records |
|---|---|---|---|---|
| 1 | 8 | 14 | 6 | 3 |
| 1 | 16 | 18 | 2 | 1 |
| 2 | 6 | 11 | 5 | 2 |
| 2 | 13 | 15 | 2 | 1 |

**Hint.** Compare the start with the latest end *so far*, not with the previous end.

*SQL · Tested on local Spark*

```sql
WITH shifts AS (SELECT * FROM VALUES
   (1, 8, 12), (1, 9, 10), (1, 11, 14), (1, 16, 18), (2, 6, 9), (2, 9, 11), (2, 13, 15) AS t(rider_id, start_h, end_h)),
m AS (SELECT *, MAX(end_h) OVER (PARTITION BY rider_id ORDER BY start_h, end_h ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS max_end FROM shifts),
g AS (SELECT *, SUM(CASE WHEN start_h <= max_end THEN 0 ELSE 1 END) OVER (PARTITION BY rider_id ORDER BY start_h, end_h ROWS UNBOUNDED PRECEDING) AS grp FROM m)
SELECT rider_id, MIN(start_h) AS start_h, MAX(end_h) AS end_h, MAX(end_h) - MIN(start_h) AS hours, COUNT(*) AS records
FROM g GROUP BY rider_id, grp ORDER BY rider_id, start_h;
```

**Why it works.** For rider 1, the record 9–10 lies completely inside 8–12. If you compared 11–14 only with the previous end (10), you would wrongly start a new block. The running maximum (12) prevents this.

**Alternative.** Generate one row per hour, remove duplicates, and count. This is simple if the units are small and the periods short.

**Performance.** Sort plus window, linear after sorting. A self-join on overlaps is quadratic.

**Follow-up.** *"Touching intervals (6–9 and 9–11): one or two?"* One here, because of `<=`. For billing, it may matter, so ask.

### SQL 54. Implied sales from stock levels

**Problem.** For each store and product: how many units were sold between snapshots, on which day did stock reach zero, and how many days of stock were left on 2 November at the average speed so far?

**Input.** `inventory`

**Expected output (from an actual run)**

| store_id | product_id | implied_sales | empty_on | days_left_on_2nov | has_gap |
|---|---|---|---|---|---|
| 1 | 101 | 39 | NULL | 2.1 | False |
| 1 | 107 | 6 | 2026-11-04 | 2 | False |
| 2 | 101 | 30 | 2026-11-04 | 2 | True |
| 2 | 108 | 12 | 2026-11-04 | 2 | False |
| 3 | 110 | 3 | 2026-11-04 | 2 | False |
| 4 | 109 | 9 | 2026-11-04 | 2 | False |

**Hint.** Stock can also rise because of deliveries. Count only decreases.

*SQL · Tested on local Spark*

```sql
WITH d AS (
  SELECT *, LAG(qty_on_hand) OVER w AS prev_qty, datediff(snapshot_date, LAG(snapshot_date) OVER w) AS gap_days
  FROM inventory WINDOW w AS (PARTITION BY store_id, product_id ORDER BY snapshot_date))
SELECT store_id, product_id, SUM(GREATEST(prev_qty - qty_on_hand, 0)) AS implied_sales,
       MIN(CASE WHEN qty_on_hand = 0 THEN snapshot_date END) AS empty_on,
       ROUND(MAX(CASE WHEN snapshot_date = DATE'2026-11-02' THEN qty_on_hand / NULLIF(prev_qty - qty_on_hand, 0) END), 1) AS days_left_on_2nov,
       MAX(gap_days) > 1 AS has_gap
FROM d GROUP BY store_id, product_id ORDER BY store_id, product_id;
```

**Why it works.** The difference between two snapshots is the net change. `GREATEST(..., 0)` ignores increases. The column `has_gap` marks product 101 in store 2, whose snapshot of 3 November is missing.

**Alternative.** Calculate the stock from movements (sales, deliveries, losses), and use snapshots only as a check. This is more precise.

**Performance.** A snapshot table grows with stores × products × days. Partial aggregates per week keep long periods fast.

**Follow-up.** *"A product sells 10, and 8 are delivered on the same day. What does the query show?"* Only 2. Snapshots hide movements in between. State this limit in the report.

### SQL 55. What did we know, and when?

**Problem.** A price table has two time axes: when the price was *valid*, and when we *recorded* it. What price did we believe on 5 November applied on 3 November? What do we believe today?

**Input.** Defined in the query

**Expected output (from an actual run)**

| label | price_on_3_nov |
|---|---|
| report created 5 Nov | 62 |
| report created today | 64 |

**Hint.** Filter by recording time first, then by validity.

*SQL · Tested on local Spark*

```sql
WITH price AS (SELECT * FROM VALUES
   (101, 62, DATE'2026-11-01', DATE'2026-11-01'), (101, 66, DATE'2026-11-04', DATE'2026-11-02'),
   (101, 64, DATE'2026-11-03', DATE'2026-11-08') AS t(product_id, price, valid_from, recorded_on)),
q AS (SELECT * FROM VALUES ('report created 5 Nov', DATE'2026-11-05'), ('report created today', DATE'2026-11-10') AS q(label, known_on))
SELECT q.label, max_by(p.price, struct(p.valid_from, p.recorded_on)) AS price_on_3_nov
FROM q JOIN price p ON p.recorded_on <= q.known_on AND p.valid_from <= DATE'2026-11-03'
GROUP BY q.label ORDER BY q.label;
```

**Why it works.** The correction was recorded on 8 November and applies from 3 November. A report from 5 November could not know it. Both answers are right for their time. This is a **bitemporal** query.

**Alternative.** Delta time travel (`TIMESTAMP AS OF`) answers "what did the table contain?" only within the retention period. For audits over years, store both axes as columns.

**Performance.** Two inequality conditions are hard to skip on. Cluster by `product_id` and keep closed versions small.

**Follow-up.** *"Finance must reproduce any report of the last eight years."* Record time for each correction, never overwrite, and store the report date with each report.

### SQL 56. Distribute a discount without losing a paisa

**Problem.** An order discount of ₹100.00 must be distributed to items in proportion to their value. The parts must be rounded to two decimals and add up to exactly 100.00.

**Input.** Defined in the query

**Expected output (from an actual run)**

| product_id | value | rounded | discount | total |
|---|---|---|---|---|
| 101 | 50.00 | 29.41 | 29.42 | 100.00 |
| 104 | 50.00 | 29.41 | 29.41 | 100.00 |
| 105 | 50.00 | 29.41 | 29.41 | 100.00 |
| 111 | 20.00 | 11.76 | 11.76 | 100.00 |

**Hint.** Round, calculate the remaining difference, and give it to one row in a defined way.

*SQL · Tested on local Spark*

```sql
WITH i AS (SELECT * FROM VALUES (101, 50.00), (104, 50.00), (105, 50.00), (111, 20.00) AS t(product_id, value)),
s AS (SELECT product_id, value, ROUND(100.00 * value / SUM(value) OVER (), 2) AS part,
             ROW_NUMBER() OVER (ORDER BY value DESC, product_id) AS rn FROM i),
f AS (SELECT product_id, value, part, part + CASE WHEN rn = 1 THEN 100.00 - SUM(part) OVER () ELSE 0 END AS discount FROM s)
SELECT product_id, value, part AS rounded, discount, SUM(discount) OVER () AS total FROM f ORDER BY product_id;
```

**Why it works.** The four rounded parts add up to 99.99. The largest row takes the missing paisa, because there it matters least in relation. The second sort key decides which of the three equal rows it is, so the result is the same on every run.

**Alternative.** The largest-remainder method: round everything down, then give 0.01 each to the rows with the largest remainder. It is fairer if there are many rows.

**Performance.** Partition the windows by `order_id` for all orders. Use `DECIMAL`, never `DOUBLE`, for money.

**Follow-up.** *"All items have the value zero."* Division by zero. Distribute equally, or by quantity, and test it.

### SQL 57. Make a slow filter fast

**Problem.** This query on a table with 4 billion orders, clustered by `order_ts`, reads all files: `WHERE date_format(order_ts, 'yyyy-MM') = '2026-10' AND CAST(store_id AS STRING) = '4'`. Rewrite it, and prove that the result is the same.

**Input.** `orders`

**Expected output (from an actual run)**

| slow_rows | fast_rows | differences |
|---|---|---|
| 2 | 2 | 0 |

**Hint.** Leave the columns alone. Change the constants.

*SQL · Tested on local Spark*

```sql
WITH slow AS (SELECT order_id FROM orders WHERE date_format(order_ts, 'yyyy-MM') = '2026-10' AND CAST(store_id AS STRING) = '4'),
fast AS (SELECT order_id FROM orders WHERE order_ts >= TIMESTAMP'2026-10-01' AND order_ts < TIMESTAMP'2026-11-01' AND store_id = 4)
SELECT (SELECT COUNT(*) FROM slow) AS slow_rows, (SELECT COUNT(*) FROM fast) AS fast_rows,
       (SELECT COUNT(*) FROM (SELECT * FROM slow EXCEPT SELECT * FROM fast)) + (SELECT COUNT(*) FROM (SELECT * FROM fast EXCEPT SELECT * FROM slow)) AS differences;
```

**Why it works.** Delta stores the minimum and maximum of a column for each file. For a filter on the plain column, whole files can be skipped. A function hides the column, so statistics cannot be used.

**Alternative.** If users always filter by month, add a generated column. For frequent filters by store *and* time, cluster by both.

**Performance.** Prove it in the query profile: number of files read and files pruned, before and after. "It feels faster" is not proof, because of caching.

**Follow-up.** *"Why `<` the first of November and not `<=` 31 October?"* `<= '2026-10-31'` ends at midnight at the *beginning* of the 31st, and loses a whole day.

### SQL 58. Replace a correlated calculation

**Problem.** For each delivered order, show the customer's average of all *earlier* orders. A colleague joined the table to itself, and it runs for hours. Write it with one pass, and list only orders of at least twice that average.

**Input.** `orders`

**Expected output (from an actual run)**

| order_id | customer_id | total_amount | avg_before | n_before |
|---|---|---|---|---|
| 1026 | 9 | 530.00 | 191.0 | 1 |

**Hint.** A frame that ends one row before the current one.

*SQL · Tested on local Spark*

```sql
WITH a AS (
  SELECT order_id, customer_id, total_amount,
         AVG(total_amount) OVER (PARTITION BY customer_id ORDER BY order_ts ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS avg_before,
         COUNT(*) OVER (PARTITION BY customer_id ORDER BY order_ts ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS n_before
  FROM orders WHERE status = 'DELIVERED')
SELECT order_id, customer_id, total_amount, ROUND(avg_before, 1) AS avg_before, n_before
FROM a WHERE total_amount >= 2 * avg_before ORDER BY order_id;
```

**Why it works.** `1 PRECEDING` excludes the current order. Otherwise a large order would raise its own average, which is a small form of data leakage.

**Alternative.** The self-join `b.customer_id = a.customer_id AND b.order_ts < a.order_ts` is correct, but a customer with n orders creates about n²/2 rows. With 100,000 orders for one business customer, that is 5 billion.

**Performance.** One sort instead of a quadratic join. The remaining risk is skew: one very active customer in one task.

**Follow-up.** *"Is a factor of two a good rule for fraud?"* It is a start. Few earlier orders make the average unreliable, so require a minimum `n_before`.

### SQL 59. Which records belong to one person?

**Problem.** Customer records are the same person if they share an email *or* a phone number, also through others: A shares an email with B, B a phone with C, so all three belong together. Assign a group ID.

**Input.** Defined in the query

**Expected output (from an actual run)**

| id | person_id |
|---|---|
| 1 | 1 |
| 2 | 1 |
| 3 | 1 |
| 4 | 4 |
| 5 | 5 |
| 6 | 6 |

**Hint.** Records are nodes, shared values are edges. Pass on the smallest ID until nothing changes.

*SQL · Tested on local Spark*

```sql
WITH RECURSIVE people AS (SELECT * FROM VALUES
   (1, 'asha@x.in', '111'), (2, 'asha@x.in', '222'), (3, 'a.rao@x.in', '222'), (4, 'imran@x.in', '444'), (5, NULL, '555'), (6, NULL, '666')
   AS t(id, email, phone)),
edges AS (SELECT DISTINCT a.id AS src, b.id AS dst FROM people a JOIN people b ON a.id <> b.id AND (a.email = b.email OR a.phone = b.phone)),
walk (start_id, id, path) AS (
  SELECT id, id, array(id) FROM people
  UNION ALL
  SELECT w.start_id, e.dst, array_append(w.path, e.dst) FROM walk w JOIN edges e ON e.src = w.id WHERE NOT array_contains(w.path, e.dst))
SELECT id, MIN(start_id) AS person_id FROM walk GROUP BY id ORDER BY id;
```

**Why it works.** The recursion walks through all connections and remembers the path, so that circles end. Each record then receives the smallest ID from which it can be reached. NULL never equals NULL, so records 5 and 6 are not joined.

**Alternative.** For large graphs, use iterative label propagation in PySpark (join and take the minimum, until nothing changes), or a graph library with connected components.

**Performance.** `OR` in the join condition prevents a hash join. Write two joins, one for each attribute, and combine them with `UNION`. Paths can also grow exponentially in dense groups, so this form is for small groups only.

**Follow-up.** *"1,000 records share the phone number 0000000000."* A placeholder value creates one giant "person". Exclude values that occur too often, and review large groups by hand.

### SQL 60. Explain the change in revenue

**Problem.** Revenue changed from October to November. Split the difference into new customers, returning customers, lost customers, and higher or lower spending of customers active in both months. The parts must add up exactly.

**Input.** `orders`

**Expected output (from an actual run)**

| customer_group | customers | revenue_change |
|---|---|---|
| lost | 4 | -2155.00 |
| spent less | 1 | -186.00 |
| returned | 1 | 516.00 |
| spent more | 4 | 757.00 |
| TOTAL | 10 | -1068.00 |

**Hint.** One row per customer with both months, then classify.

*SQL · Tested on local Spark*

```sql
WITH m AS (
  SELECT customer_id, SUM(CASE WHEN month(order_ts) = 10 THEN total_amount ELSE 0 END) AS oct,
         SUM(CASE WHEN month(order_ts) = 11 THEN total_amount ELSE 0 END) AS nov, MIN(order_ts) AS first_order
  FROM orders WHERE status = 'DELIVERED' AND order_ts < TIMESTAMP'2026-12-01' GROUP BY customer_id),
c AS (SELECT nov - oct AS diff, CASE WHEN oct = 0 AND nov = 0 THEN 'not involved'
        WHEN oct = 0 AND first_order >= TIMESTAMP'2026-11-01' THEN 'new' WHEN oct = 0 THEN 'returned'
        WHEN nov = 0 THEN 'lost' WHEN nov >= oct THEN 'spent more' ELSE 'spent less' END AS reason FROM m)
SELECT COALESCE(reason, 'TOTAL') AS customer_group, COUNT(*) AS customers, SUM(diff) AS revenue_change
FROM c WHERE reason <> 'not involved' GROUP BY ROLLUP (reason) ORDER BY GROUPING(reason), revenue_change;
```

**Why it works.** Each customer is in exactly one class, and `nov - oct` is their full contribution. So the total is exactly the difference of both months: 2,734 − 3,802 = −1,068. `ROLLUP` adds the total row.

**Alternative.** A split by price, quantity and product mix answers "what changed in the basket?" instead of "who changed?".

**Performance.** One scan and one aggregation. The filter on `order_ts` should also have a lower limit in production. Then "new" needs the first order date from the customer table.

**Follow-up.** *"What do you tell the CEO?"* First that November has only ten days. Then which group explains most of the change, and one proposal. A number without an explanation creates the next question.
