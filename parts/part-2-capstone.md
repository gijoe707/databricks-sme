# Part 2: Capstone project

## What you build

You build the KiranaKart lakehouse from raw files to a dashboard, with one AI feature, and deploy it as code. The project is small enough for Free Edition and complete enough for an interview: every point that a senior interviewer asks about exists in it.

All files are in the folder `code/capstone`. The text below prints them and explains why they look the way they do. Type them yourself, or copy them and change them. Only what you have changed and broken will you be able to explain in an interview.

| Requirement | How you meet it |
|---|---|
| Batch ingestion | Order files with Auto Loader |
| Change data capture | Customer changes with `AUTO CDC`, types 1 and 2 |
| Streaming | App events with watermark and removal of duplicates |
| Medallion layers | Bronze, silver and gold in Unity Catalog |
| Data quality | Rules in one place, quarantine with reasons, a gate that stops the job |
| Governance | Grants, tags, one ABAC policy |
| Orchestration | A job with parameters and a quality gate |
| CI/CD | A bundle with two targets, and tests that run without a workspace |
| Monitoring | A freshness alert and queries on system tables |
| Serving | A metric view and a dashboard |
| Generative AI | Ticket classification with a measured accuracy |

**The most important idea is the manifest.** The generator knows how many good, repeated and bad rows it created, and what the revenue must be. It writes these numbers next to the data. So you never have to *believe* that your pipeline is correct. You can prove it.

### What was tested

The generator, the rules, the transformations and the evaluation were tested with `pytest` (12 tests passed, local Spark). These tests run the logic of the pipeline on three generated days and compare counts, revenue, reasons and joins with the manifest. The notebooks, pipeline files, SQL and YAML files need a workspace. They were checked for correct syntax and against the documentation, but they were not executed here.

## Architecture

```text
 SOURCES                BRONZE                SILVER                         GOLD                  CONSUMERS
 (generated)            append only           typed, checked, one version    business tables

 orders/*.json    --->  orders_raw      --->  orders (AUTO CDC type 1) --->  fct_orders      --->  sales_metrics
                                         \--> orders_quarantine               |                     (metric view)
                                              order_items                     +-> daily_store_       |
 customer_        --->  customer_       --->  customers (type 1, PII)         |   revenue            v
 changes/*.json         changes_raw      \--> customers_scd2 (city only) -----+                    dashboard
 app_events/*.json ---> app_events_raw  --->  app_events (watermark)   --->  funnel_daily          Genie
 products/*.csv   --->  products
 expected/*.json  ------------------------------------------------------->  quality_gate (compares all layers)

 Around it:  Unity Catalog (grants, tags, ABAC, lineage) | Lakeflow Jobs | bundle + CI | alert + system tables
```

### Decisions you must be able to defend

| Decision | Reason | Alternative and when it is better |
|---|---|---|
| Orders with `AUTO CDC` type 1 instead of a simple append | A repeated file or a changed status must not create a second row | Append-only, if the source guarantees each order exactly once and never changes it |
| City history separate from personal data | Erasing a person changes one current table, not the history | One table, if the business needs the name at a point in time |
| Gold as materialized views | A late or corrected order corrects the revenue as well | Streaming table, if the volume is too large for recalculation and data is only appended |
| Explicit schemas in bronze, with a rescued data column | A surprise in the data does not change the table and does not get lost | Schema evolution, if you do not control the source and need new columns at once |
| One triggered pipeline per day | The business reads the numbers in the morning | Continuous, if someone acts within minutes on the result |
| Quality gate after the pipeline | Row rules cannot see that a whole file is missing | A gate *before* publishing (write, audit, publish), if a wrong number causes damage at once |

## Repository

```text
capstone/
  databricks.yml            targets dev and prod
  pyproject.toml            package and test settings
  resources/                pipeline.yml, job.yml, alert.yml
  src/kirana/               plain Python: generator, rules, transforms, evaluate, tickets
  src/pipeline/             bronze.py, silver.py, gold.py      (declarative pipeline)
  src/notebooks/            m1_bronze, generate_day, quality_gate, evaluate_tickets
  sql/                      01_setup, 02_metric_view, 03_governance
  tests/                    run on your computer: pytest
```

The split is on purpose. Everything in `src/kirana` runs without Databricks, so you can test it in seconds and in every pull request. The files in `src/pipeline` only connect these functions with tables.

## Milestone 1: foundations and bronze (Day 7)

**Goal:** environments exist, one command creates known data, and bronze can be rebuilt at any time.

**Step 1.** Create the catalog, schemas and volumes.

**`sql/01_setup.sql`**

*SQL · Not executed here*

```sql
-- Run once per catalog. Replace kirana_dev with kirana_prod for the second environment.
CREATE CATALOG IF NOT EXISTS kirana_dev;
CREATE SCHEMA IF NOT EXISTS kirana_dev.bronze     COMMENT 'Raw data. Engineers only.';
CREATE SCHEMA IF NOT EXISTS kirana_dev.silver     COMMENT 'Clean data, one version of the truth.';
CREATE SCHEMA IF NOT EXISTS kirana_dev.gold       COMMENT 'Business tables and metrics.';
CREATE SCHEMA IF NOT EXISTS kirana_dev.governance COMMENT 'Functions, erasure requests, evaluation results.';
CREATE VOLUME IF NOT EXISTS kirana_dev.bronze.landing;
CREATE VOLUME IF NOT EXISTS kirana_dev.bronze.state;     -- checkpoints of milestone 1
```

If your workspace does not allow a new catalog, use the existing one and add a prefix to the schema names.

**Step 2.** Read the generator. Look at three points: the random numbers depend only on the day, the bad rows are planned, and `write_day` returns the expected result.

**`src/kirana/generator.py`**

*Python · Tested with pytest*

```python
"""Creates one day of KiranaKart source files. The same day always gives the same bytes."""
import csv, io, json, random
from datetime import date, datetime, timedelta
from pathlib import Path

CITIES = {1: "Bengaluru", 2: "Mumbai", 3: "Delhi", 4: "Hyderabad"}
PRODUCTS = [(101, "Milk 1L", "Dairy", 62), (104, "Brown Bread", "Bakery", 55), (105, "Eggs 12", "Bakery", 96),
            (106, "Bananas 1kg", "Fruit", 58), (108, "Rice 5kg", "Staples", 420), (111, "Cola 2L", "Beverages", 95)]
FIRST_DAY = date(2026, 11, 1)
N_CUSTOMERS, N_ORDERS = 200, 500


def _ts(day: date, rnd: random.Random) -> datetime:
    return datetime(day.year, day.month, day.day, 6) + timedelta(seconds=rnd.randrange(16 * 3600))


def customer_changes(day: date) -> list[dict]:
    """Day 1: a full load. Later days: 10 moves, 2 deletions, one repeated event, and a random order."""
    if day == FIRST_DAY:
        rnd = random.Random(1)
        return [{"customer_id": c, "name": f"Customer {c}", "email": f"c{c}@example.com",
                 "city": rnd.choice(list(CITIES.values())), "op": "INSERT",
                 "change_ts": "2026-11-01T00:00:00Z"} for c in range(1, N_CUSTOMERS + 1)]
    n = (day - FIRST_DAY).days
    rnd = random.Random(f"cdc-{day}")
    out = []
    movers = rnd.sample(range(1, 151), 10)                      # customers 1 to 150 may move
    for i, c in enumerate(movers):
        out.append({"customer_id": c, "name": f"Customer {c}", "email": f"c{c}@example.com",
                    "city": rnd.choice(list(CITIES.values())), "op": "UPDATE",
                    "change_ts": f"{day}T{7 + i:02d}:00:00Z"})
    for c in (200 - 2 * n, 199 - 2 * n):                        # customers from the end are deleted
        out.append({"customer_id": c, "name": None, "email": None, "city": None, "op": "DELETE",
                    "change_ts": f"{day}T20:00:00Z"})
    out.append(dict(out[0]))                                    # repeated delivery
    rnd.shuffle(out)                                            # out of order
    return out


def orders(day: date) -> tuple[list[dict], dict]:
    """500 good orders, 5 repeated ones and 6 bad ones, plus the numbers that a correct pipeline must produce."""
    rnd = random.Random(f"orders-{day}")
    n = (day - FIRST_DAY).days
    good = []
    for i in range(N_ORDERS):
        placed = _ts(day, rnd)
        items = [{"product_id": p[0], "quantity": rnd.randint(1, 3), "unit_price": p[3]}
                 for p in rnd.sample(PRODUCTS, rnd.randint(1, 3))]
        cancelled = rnd.random() < 0.04
        good.append({
            "order_id": n * 10_000 + i + 1, "customer_id": rnd.randint(1, 180), "store_id": rnd.choice([1, 1, 2, 3, 4]),
            "status": "CANCELLED" if cancelled else "DELIVERED",
            "order_ts": placed.isoformat() + "Z",
            "delivered_ts": None if cancelled else (placed + timedelta(minutes=rnd.randint(9, 45))).isoformat() + "Z",
            "total_amount": str(sum(x["quantity"] * x["unit_price"] for x in items)), "items": items})
    repeated = [dict(o) for o in rnd.sample(good, 5)]
    bad = []
    for i, change in enumerate([{"order_id": None}, {"order_id": None}, {"total_amount": "-50"},
                                {"total_amount": "abc"}, {"total_amount": None}, {"status": "LOST"}]):
        row = {**good[i], "order_id": n * 10_000 + 9_001 + i, **change}
        bad.append(row)
    rows = good + repeated + bad
    rnd.shuffle(rows)
    expected = {"day": str(day), "bronze": len(rows), "silver": len(good), "quarantine": len(bad),
                "revenue": sum(int(o["total_amount"]) for o in good if o["status"] == "DELIVERED")}
    return rows, expected


def app_events(day: date) -> list[dict]:
    """Search, add to cart and pay. 2% are sent twice."""
    rnd = random.Random(f"events-{day}")
    out, event_id = [], (day - FIRST_DAY).days * 100_000
    for _ in range(1000):
        t, c = _ts(day, rnd), rnd.randint(1, 180)
        for step, chance in (("search", 1.0), ("add_to_cart", 0.6), ("checkout", 0.7)):
            if rnd.random() > chance:
                break
            event_id += 1
            t += timedelta(seconds=rnd.randint(5, 90))
            out.append({"event_id": event_id, "customer_id": c, "event_type": step, "event_ts": t.isoformat() + "Z"})
    out += rnd.sample(out, len(out) // 50)
    return out


def write_day(landing: str, day: date) -> dict:
    """File names depend only on the day, so a second run replaces the files instead of adding new ones."""
    root, (rows, expected) = Path(landing), orders(day)
    events = app_events(day)
    expected["events"] = len({e["event_id"] for e in events})
    for name, data in (("orders", rows), ("customer_changes", customer_changes(day)), ("app_events", events)):
        (root / name).mkdir(parents=True, exist_ok=True)
        (root / name / f"{day}.json").write_text("\n".join(json.dumps(r) for r in data), encoding="utf-8")
    (root / "expected").mkdir(parents=True, exist_ok=True)
    (root / "expected" / f"{day}.json").write_text(json.dumps(expected), encoding="utf-8")
    buf = io.StringIO(newline="")
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(["product_id", "name", "category", "unit_price"])
    w.writerows(PRODUCTS)
    (root / "products").mkdir(parents=True, exist_ok=True)
    (root / "products" / "products.csv").write_text(buf.getvalue(), encoding="utf-8")
    return expected
```

For each day it creates 511 order rows: 500 good ones, 5 repeated ones and 6 bad ones. Over the seven days from 1 to 7 November 2026, the correct results are:

| Number | 7 days |
|---|---|
| Order rows in bronze | 3,577 |
| Orders in silver | 3,500 |
| Rows in quarantine | 42 |
| Revenue of delivered orders | ₹1,782,404 |
| Different app events | 14,144 |
| Active customers | 188 |
| Rows in the city history | 244 |

(These figures come from running the generator. The last one ignores "moves" to the same city, because they are not a change.)

**Step 3.** Load the orders with Auto Loader.

**`src/notebooks/m1_bronze.py`**

*Python · Not executed here*

```python
# Databricks notebook source
# Milestone 1: files to bronze with Auto Loader. Milestone 2 replaces this notebook with a pipeline.
import os, sys
from datetime import date, timedelta
sys.path.append(os.path.abspath(".."))
from kirana.generator import FIRST_DAY, write_day

dbutils.widgets.text("catalog", "kirana_dev")
dbutils.widgets.text("days", "3")
dbutils.widgets.dropdown("reset", "false", ["false", "true"])
catalog, days = dbutils.widgets.get("catalog"), int(dbutils.widgets.get("days"))
landing, state = f"/Volumes/{catalog}/bronze/landing", f"/Volumes/{catalog}/bronze/state/m1_orders"
target = f"{catalog}.bronze.m1_orders_raw"

expected = [write_day(landing, FIRST_DAY + timedelta(days=d)) for d in range(days)]

# COMMAND ----------
if dbutils.widgets.get("reset") == "true":
    spark.sql(f"DROP TABLE IF EXISTS {target}")
    dbutils.fs.rm(state, recurse=True)          # the table and its checkpoint always belong together

SCHEMA = """order_id BIGINT, customer_id INT, store_id INT, status STRING, order_ts STRING, delivered_ts STRING,
            total_amount STRING, items ARRAY<STRUCT<product_id: INT, quantity: INT, unit_price: INT>>"""
(spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json").option("rescuedDataColumn", "_rescued_data")
    .schema(SCHEMA).load(f"{landing}/orders/")
    .selectExpr("*", "_metadata.file_path AS _source_file", "current_timestamp() AS _ingested_at")
    .writeStream.option("checkpointLocation", state)
    .trigger(availableNow=True).toTable(target).awaitTermination())

# COMMAND ----------
got, want = spark.table(target).count(), sum(e["bronze"] for e in expected)
print("bronze rows:", got, "expected:", want)
assert got == want, "row count does not match the manifest"
```

**Done when:** you delete the bronze table, run one notebook again and get the same number of rows.

**The trap in this milestone.** Delete only the table and run the notebook with `reset = false`. The table then stays empty, and the assertion fails. The checkpoint remembers that all files were already processed. A checkpoint and its target are one unit: delete both or neither. Do this on purpose, and note it as your first failure story.

**Questions to answer in your notes:** Why does a second run without a reset add no rows? What happens if you overwrite a file that was already processed? (By default, nothing: Auto Loader processes a path once, unless `cloudFiles.allowOverwrites` is set.)

## Milestone 2: silver, CDC and orchestration (Day 14)

**Goal:** one job run brings new data through all layers, and running it again changes nothing.

**Step 1. Rules and transformations.** The rules are data, not code. The same dictionary controls the pipeline, the tests and the reasons in quarantine.

**`src/kirana/rules.py`**

*Python · Tested with pytest*

```python
"""Data quality rules as SQL expressions. One place, used by the pipeline, the tests and the reports."""
ORDER_RULES = {
    "order_id_present": "order_id IS NOT NULL",
    "amount_is_valid": "amount IS NOT NULL AND amount >= 0",
    "status_is_known": "status IN ('PLACED', 'DELIVERED', 'CANCELLED')",
    "delivery_after_order": "delivered_ts IS NULL OR delivered_ts >= order_ts",
}


def failed_rules(rules: dict[str, str]) -> str:
    """An SQL expression that returns the names of all failed rules. A null result counts as failed."""
    parts = [f"IF(coalesce({sql}, false), NULL, '{name}')" for name, sql in rules.items()]
    return "array_compact(array(" + ", ".join(parts) + "))"
```

**`src/kirana/transforms.py`**

*Python · Tested with pytest*

```python
"""Pure functions: DataFrame in, DataFrame out. No reading, no writing, no settings."""
from pyspark.sql import DataFrame, functions as F

from kirana.rules import ORDER_RULES, failed_rules


def type_orders(raw: DataFrame) -> DataFrame:
    """Casts text to types. A value that cannot be cast becomes null and fails a rule later."""
    return (raw
        .withColumn("amount", F.expr("try_cast(total_amount AS DECIMAL(10,2))"))
        .withColumn("order_ts", F.expr("try_cast(order_ts AS TIMESTAMP)"))
        .withColumn("delivered_ts", F.expr("try_cast(delivered_ts AS TIMESTAMP)"))
        .withColumn("failed_rules", F.expr(failed_rules(ORDER_RULES))))


def order_lines(orders: DataFrame) -> DataFrame:
    return (orders.select("order_id", "store_id", "status", "order_ts", F.explode("items").alias("i"))
        .select("order_id", "store_id", "status", "order_ts", "i.product_id", "i.quantity",
                F.expr("CAST(i.quantity * i.unit_price AS DECIMAL(12,2))").alias("line_amount")))


def city_at_order_time(orders: DataFrame, history: DataFrame) -> DataFrame:
    """Joins the city that was valid when the order was placed. The end is exclusive."""
    h = history.select(F.col("customer_id").alias("h_id"), F.col("city").alias("customer_city"), "__START_AT", "__END_AT")
    return (orders.join(h, (F.col("customer_id") == F.col("h_id")) & (F.col("order_ts") >= F.col("__START_AT"))
                          & (F.col("__END_AT").isNull() | (F.col("order_ts") < F.col("__END_AT"))), "left")
        .drop("h_id", "__START_AT", "__END_AT"))
```

`coalesce(..., false)` decides that "unknown" counts as failed. Without it, an order with an empty amount would be neither good nor bad, and nobody would notice that it is missing.

**Step 2. Tests.** Run `pip install -e ".[dev]"` and then `pytest`.

**`tests/test_pipeline_logic.py`**

*Python · Tested with pytest*

```python
"""Runs the logic of the pipeline on 3 generated days and compares it with the known numbers."""
from datetime import date
import pytest
from pyspark.sql import Window, functions as F
from kirana import generator as g
from kirana.transforms import city_at_order_time, order_lines, type_orders

DAYS = [date(2026, 11, d) for d in (1, 2, 3)]
SCHEMA = ("order_id BIGINT, customer_id INT, store_id INT, status STRING, order_ts STRING, delivered_ts STRING, "
          "total_amount STRING, items ARRAY<STRUCT<product_id: INT, quantity: INT, unit_price: INT>>")


@pytest.fixture(scope="module")
def data(spark):
    rows, want = [], []
    for d in DAYS:
        r, e = g.orders(d)
        rows += r
        want.append(e)
    typed = type_orders(spark.createDataFrame(rows, SCHEMA)).cache()
    w = Window.partitionBy("order_id").orderBy(F.desc("order_ts"))          # what AUTO CDC does in the pipeline
    silver = (typed.where("size(failed_rules) = 0").withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn").cache())
    return typed, silver, want


def test_counts_and_revenue(data):
    typed, silver, want = data
    assert typed.count() == sum(e["bronze"] for e in want)
    assert typed.where("size(failed_rules) > 0").count() == sum(e["quarantine"] for e in want)
    got = silver.agg(F.count("*"), F.sum(F.expr("IF(status = 'DELIVERED', amount, 0)"))).first()
    assert (got[0], int(got[1])) == (sum(e["silver"] for e in want), sum(e["revenue"] for e in want))


def test_reasons(data):
    typed, _, _ = data
    got = {r[0]: r[1] for r in typed.select(F.explode("failed_rules").alias("r")).groupBy("r").count().collect()}
    assert got == {"order_id_present": 6, "amount_is_valid": 9, "status_is_known": 3}


def test_lines_add_up_to_order_total(data):
    _, silver, _ = data
    lines = order_lines(silver).groupBy("order_id").agg(F.sum("line_amount").alias("s"))
    assert silver.join(lines, "order_id").where("s <> amount").count() == 0


def test_city_join_keeps_every_order_once(spark, data):
    _, silver, _ = data
    ev = [(r["customer_id"], r["city"], r["op"], r["change_ts"]) for d in DAYS for r in g.customer_changes(d)]
    w = Window.partitionBy("customer_id").orderBy("ts")
    hist = (spark.createDataFrame(ev, "customer_id INT, city STRING, op STRING, change_ts STRING").distinct()
            .withColumn("ts", F.to_timestamp("change_ts")).withColumn("__END_AT", F.lead("ts").over(w))
            .withColumnRenamed("ts", "__START_AT").where("op <> 'DELETE'"))
    out = city_at_order_time(silver, hist)
    assert out.count() == silver.count()
    assert out.where("customer_city IS NULL").count() == 0
```

The last test is the one to mention in an interview. A point-in-time join has two typical errors: it loses rows (no version matches) or it multiplies rows (two versions match). One line checks each.

**Step 3. The pipeline.**

**`src/pipeline/bronze.py`**

*Python · Not executed here*

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING = f"/Volumes/{spark.conf.get('kirana.catalog')}/bronze/landing"
SOURCES = {
    "orders": """order_id BIGINT, customer_id INT, store_id INT, status STRING, order_ts STRING, delivered_ts STRING,
                 total_amount STRING, items ARRAY<STRUCT<product_id: INT, quantity: INT, unit_price: INT>>""",
    "customer_changes": "customer_id INT, name STRING, email STRING, city STRING, op STRING, change_ts TIMESTAMP",
    "app_events": "event_id BIGINT, customer_id INT, event_type STRING, event_ts TIMESTAMP",
}


def bronze_table(name: str, schema: str) -> None:
    @dp.table(name=f"bronze.{name}_raw", comment=f"Raw {name}, exactly as delivered",
              table_properties={"pipelines.reset.allowed": "false"})       # a full refresh must not delete raw data
    def load():
        return (spark.readStream.format("cloudFiles")
                .option("cloudFiles.format", "json").option("rescuedDataColumn", "_rescued_data")
                .schema(schema).load(f"{LANDING}/{name}/")
                .withColumn("_source_file", F.col("_metadata.file_path"))
                .withColumn("_ingested_at", F.current_timestamp()))


for source, ddl in SOURCES.items():
    bronze_table(source, ddl)


@dp.materialized_view(name="bronze.products", comment="Small reference file, read completely each time")
def products():
    return (spark.read.option("header", True).schema("product_id INT, name STRING, category STRING, unit_price DECIMAL(10,2)")
            .csv(f"{LANDING}/products/"))
```

**`src/pipeline/silver.py`**

*Python · Not executed here*

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from kirana.transforms import order_lines, type_orders

# ---------------------------------------------------------------- orders: check once, then split
@dp.temporary_view
def orders_checked():
    return type_orders(spark.readStream.table("bronze.orders_raw"))


@dp.temporary_view
def orders_good():
    return spark.readStream.table("orders_checked").where("size(failed_rules) = 0")


@dp.table(name="silver.orders_quarantine", comment="Rejected orders with the names of the failed rules")
def orders_quarantine():
    return spark.readStream.table("orders_checked").where("size(failed_rules) > 0")


# One row per order. Repeated deliveries disappear, and a later change of an order would replace the row.
dp.create_streaming_table("silver.orders", cluster_by=["order_ts", "store_id"])
dp.create_auto_cdc_flow(
    target="silver.orders", source="orders_good", keys=["order_id"], sequence_by=F.col("order_ts"),
    except_column_list=["total_amount", "failed_rules", "_rescued_data", "_source_file", "_ingested_at"],
    stored_as_scd_type=1)


@dp.materialized_view(name="silver.order_items")
@dp.expect_or_fail("line_is_positive", "line_amount > 0")
def order_items():
    return order_lines(spark.read.table("silver.orders"))


# ---------------------------------------------------------------- customers: current state and history
CDC = dict(source="bronze.customer_changes_raw", keys=["customer_id"], sequence_by=F.col("change_ts"),
           apply_as_deletes=F.expr("op = 'DELETE'"))

dp.create_streaming_table("silver.customers", comment="Current customers, with personal data")
dp.create_auto_cdc_flow(target="silver.customers", column_list=["customer_id", "name", "email", "city"],
                        stored_as_scd_type=1, **CDC)

dp.create_streaming_table("silver.customers_scd2", comment="History of the city. No personal data on purpose")
dp.create_auto_cdc_flow(target="silver.customers_scd2", column_list=["customer_id", "city"],
                        stored_as_scd_type=2, **CDC)


# ---------------------------------------------------------------- app events: a real stream with state
@dp.table(name="silver.app_events")
@dp.expect_or_drop("event_id_present", "event_id IS NOT NULL")
def app_events():
    return (spark.readStream.table("bronze.app_events_raw")
            .withWatermark("event_ts", "2 hours")
            .dropDuplicatesWithinWatermark(["event_id"])
            .select("event_id", "customer_id", "event_type", "event_ts"))
```

Four details:

- `sequence_by` for orders is `order_ts`, because these orders never change. If your source sends status changes, use the time of the change. Otherwise an old status can win.
- `AUTO CDC` expects at most one *different* change per key and sequence value. The repeated rows here are identical, so they do no harm.
- `silver.customers_scd2` has the columns `__START_AT` and `__END_AT`. The current version has an empty `__END_AT`.
- The watermark for app events is 2 hours. If you load day 5 and then day 2, the events of day 2 are too late and disappear without an error. The quality gate finds this. It is the second failure to create on purpose.

**`src/pipeline/gold.py`**

*Python · Not executed here*

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

from kirana.transforms import city_at_order_time


@dp.materialized_view(name="gold.fct_orders", cluster_by=["order_date", "store_id"], comment="One row per valid order")
def fct_orders():
    joined = city_at_order_time(spark.read.table("silver.orders"), spark.read.table("silver.customers_scd2"))
    return joined.select("order_id", F.to_date("order_ts").alias("order_date"), "order_ts", "store_id", "customer_id",
                         "customer_city", "status", "amount",
                         F.expr("timestampdiff(MINUTE, order_ts, delivered_ts)").alias("delivery_minutes"))


@dp.materialized_view(name="gold.daily_store_revenue")
def daily_store_revenue():
    return (spark.read.table("gold.fct_orders").where("status = 'DELIVERED'")
            .groupBy("order_date", "store_id")
            .agg(F.count("*").alias("orders"), F.sum("amount").alias("revenue")))


@dp.materialized_view(name="gold.funnel_daily")
def funnel_daily():
    e = spark.read.table("silver.app_events").groupBy(F.to_date("event_ts").alias("event_date"))
    return e.agg(*[F.count_if(F.col("event_type") == s).alias(s) for s in ("search", "add_to_cart", "checkout")])
```

**Step 4. The quality gate and the job.**

**`src/notebooks/generate_day.py`**

*Python · Not executed here*

```python
# Databricks notebook source
# Writes the files of one day. In real life, the source systems do this.
import os, sys
from datetime import date
sys.path.append(os.path.abspath(".."))
from kirana.generator import write_day

dbutils.widgets.text("catalog", "kirana_dev")
dbutils.widgets.text("run_date", "2026-11-01")
expected = write_day(f"/Volumes/{dbutils.widgets.get('catalog')}/bronze/landing", date.fromisoformat(dbutils.widgets.get("run_date")))
dbutils.jobs.taskValues.set(key="expected_orders", value=expected["silver"])
print(expected)
```

**`src/notebooks/quality_gate.py`**

*Python · Not executed here*

```python
# Databricks notebook source
# Compares the tables with the manifest of the source. A failed check raises, so the task turns red.
dbutils.widgets.text("catalog", "kirana_dev")
c = dbutils.widgets.get("catalog")
want = spark.read.schema("day DATE, bronze INT, silver INT, quarantine INT, revenue BIGINT, events INT") \
            .json(f"/Volumes/{c}/bronze/landing/expected/").selectExpr(
                "sum(bronze) bronze", "sum(silver) silver", "sum(quarantine) quarantine", "sum(revenue) revenue", "sum(events) events").first()
one = lambda sql: spark.sql(sql).first()[0]
checks = {
    "bronze rows":      (one(f"SELECT count(*) FROM {c}.bronze.orders_raw"), want.bronze),
    "silver orders":    (one(f"SELECT count(*) FROM {c}.silver.orders"), want.silver),
    "quarantine rows":  (one(f"SELECT count(*) FROM {c}.silver.orders_quarantine"), want.quarantine),
    "gold revenue":     (int(one(f"SELECT sum(revenue) FROM {c}.gold.daily_store_revenue")), want.revenue),
    "app events":       (one(f"SELECT count(*) FROM {c}.silver.app_events"), want.events),
    "current versions": (one(f"SELECT count(*) FROM {c}.silver.customers_scd2 WHERE __END_AT IS NULL"),
                         one(f"SELECT count(*) FROM {c}.silver.customers")),
    "customers with two current versions": (one(f"""SELECT count(*) FROM (SELECT customer_id FROM {c}.silver.customers_scd2
                         WHERE __END_AT IS NULL GROUP BY customer_id HAVING count(*) > 1)"""), 0),
}
failed = {k: v for k, v in checks.items() if v[0] != v[1]}
for name, (got, exp) in checks.items():
    print("OK  " if name not in failed else "FAIL", name, "got", got, "expected", exp)
if failed:
    raise AssertionError(f"quality gate failed: {failed}")
```

**`databricks.yml`**

*YAML · Not executed here*

```yaml
bundle:
  name: kirana-capstone

include:
  - resources/*.yml

variables:
  catalog:
    description: Catalog for all tables of this environment
  warehouse_id:
    description: SQL warehouse for the alert
  notify:
    default: data-oncall@example.com

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://adb-1111111111111111.1.azuredatabricks.net
    variables:
      catalog: kirana_dev
  prod:
    mode: production
    workspace:
      host: https://adb-2222222222222222.2.azuredatabricks.net
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}
    variables:
      catalog: kirana_prod
    run_as:
      service_principal_name: 11111111-aaaa-bbbb-cccc-222222222222
```

**`resources/pipeline.yml`**

*YAML · Not executed here*

```yaml
resources:
  pipelines:
    kirana:
      name: kirana_medallion
      serverless: true
      catalog: ${var.catalog}
      schema: silver
      root_path: ../src                 # added to sys.path, so "from kirana..." works
      libraries:
        - glob:
            include: ../src/pipeline/**
      configuration:
        kirana.catalog: ${var.catalog}
```

**`resources/job.yml`**

*YAML · Not executed here*

```yaml
resources:
  jobs:
    kirana_daily:
      name: kirana_daily
      max_concurrent_runs: 1
      parameters:
        - name: run_date
          default: "2026-11-01"
        - name: catalog
          default: ${var.catalog}
      tasks:
        - task_key: generate_day
          notebook_task:
            notebook_path: ../src/notebooks/generate_day.py
        - task_key: refresh
          depends_on:
            - task_key: generate_day
          pipeline_task:
            pipeline_id: ${resources.pipelines.kirana.id}
          max_retries: 1
        - task_key: quality_gate
          depends_on:
            - task_key: refresh
          notebook_task:
            notebook_path: ../src/notebooks/quality_gate.py
      email_notifications:
        on_failure:
          - ${var.notify}
```

On Free Edition you have one workspace. Use the same host for both targets, two catalogs, and remove `run_as` if you cannot create a service principal. Then deploy and run seven days:

*Command line · Not executed here*

```bash
databricks bundle validate -t dev
databricks bundle deploy   -t dev
for d in 01 02 03 04 05 06 07; do
  databricks bundle run kirana_daily -t dev --params run_date=2026-11-$d
done
```

**Done when:** the job runs from start to end; a second run for the same day changes no number; the quarantine table has 6 rows per day; and this query returns no row:

*SQL · Not executed here*

```sql
SELECT customer_id, count_if(__END_AT IS NULL) AS current_rows
FROM kirana_dev.silver.customers_scd2 GROUP BY customer_id HAVING current_rows > 1;
```

**Look at the quarantine as an operator would:**

*SQL · Not executed here*

```sql
SELECT rule, count(*) AS rows, min(_ingested_at) AS first_seen
FROM kirana_dev.silver.orders_quarantine LATERAL VIEW explode(failed_rules) AS rule
GROUP BY rule ORDER BY rows DESC;
```

Expected per day: 3 rows with an invalid amount, 2 without an order ID and 1 with an unknown status.

### Extension: a real event stream

With an Azure subscription, replace the files for app events by Event Hubs. Event Hubs speaks the Kafka protocol. With a Unity Catalog service credential, no key is stored anywhere:

*Python · Not executed here*

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(name="bronze.app_events_raw", table_properties={"pipelines.reset.allowed": "false"})
def app_events_raw():
    return (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "<namespace>.servicebus.windows.net:9093")
        .option("subscribe", "app-events")
        .option("databricks.serviceCredential", "kirana-eventhubs")
        .option("startingOffsets", "earliest")
        .load()
        .select(F.from_json(F.col("value").cast("string"),
                            "event_id BIGINT, customer_id INT, event_type STRING, event_ts TIMESTAMP").alias("e"),
                "topic", "partition", "offset", F.col("timestamp").alias("_enqueued_at"))
        .select("e.*", "topic", "partition", "offset", "_enqueued_at"))
```

The managed identity behind the credential needs the role *Azure Event Hubs Data Receiver*. Keep topic, partition and offset: they are the only proof of what you received. Event Hubs bills while it is idle, so delete the namespace on the same day.

## Milestone 3: governance, serving and AI (Day 22)

**Goal:** the right people see the right data, one definition of revenue exists, and the AI feature has a measured quality.

**Step 1. Access and masking.**

**`sql/03_governance.sql`**

*SQL · Not executed here*

```sql
-- 1. Who may read what. Groups are account groups.
GRANT USE CATALOG ON CATALOG kirana_dev TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA kirana_dev.gold TO `analysts`;
GRANT USE SCHEMA ON SCHEMA kirana_dev.silver TO `analysts`;
GRANT SELECT ON TABLE kirana_dev.silver.customers TO `analysts`;      -- emails are masked below

-- 2. Mark personal data. 'pii' must exist as a governed tag.
ALTER TABLE kirana_dev.silver.customers ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER TABLE kirana_dev.silver.customers ALTER COLUMN name  SET TAGS ('pii' = 'name');

-- 3. One policy for the whole catalog
CREATE OR REPLACE FUNCTION kirana_dev.governance.redact(v STRING) RETURNS STRING RETURN '[REDACTED]';
CREATE POLICY mask_pii ON CATALOG kirana_dev
COMMENT 'Redact personal data for everyone except approved readers'
COLUMN MASK kirana_dev.governance.redact
TO `account users` EXCEPT `pii-readers`
FOR TABLES MATCH COLUMNS has_tag('pii') AS c ON COLUMN c;

-- 4. Acceptance, run as the test user: only [REDACTED]
SELECT DISTINCT email FROM kirana_dev.silver.customers;
```

The policy follows the tag. If someone adds a table with a tagged column next year, it is protected without a new command. Remember the limits from Day 16: the tag must be set on each column, because column tags are not inherited, and compute must support ABAC.

**Step 2. One definition of revenue.**

**`sql/02_metric_view.sql`**

*SQL · Not executed here*

```sql
CREATE OR REPLACE VIEW kirana_dev.gold.sales_metrics WITH METRICS LANGUAGE YAML AS
$$
  version: 1.1
  comment: "Delivered sales. Single definition for dashboards and Genie"
  source: kirana_dev.gold.fct_orders
  filter: source.status = 'DELIVERED'
  fields:
    - name: Order Date
      expr: source.order_date
    - name: Store
      expr: source.store_id
    - name: Customer City
      expr: source.customer_city
  measures:
    - name: Revenue
      expr: SUM(source.amount)
    - name: Orders
      expr: COUNT(1)
    - name: Average Order Value
      expr: SUM(source.amount) / COUNT(1)
    - name: Average Delivery Minutes
      expr: AVG(source.delivery_minutes)
$$;

-- Acceptance: must return no row
SELECT m.d, m.s, m.revenue AS metric_view, g.revenue AS gold
FROM (SELECT `Order Date` AS d, `Store` AS s, MEASURE(`Revenue`) AS revenue FROM kirana_dev.gold.sales_metrics GROUP BY ALL) m
FULL OUTER JOIN kirana_dev.gold.daily_store_revenue g ON m.d = g.order_date AND m.s = g.store_id
WHERE m.revenue IS DISTINCT FROM g.revenue;
```

**Step 3. The dashboard.** Create an AI/BI dashboard on `gold.sales_metrics` with four elements: revenue per day (line), revenue per store (bar), average delivery minutes (counter), and the number of quarantined rows (counter). The last one is unusual and good: users see the quality next to the numbers. Then put it under version control:

*Command line · Not executed here*

```bash
databricks bundle generate dashboard --existing-id <dashboard-id> --resource sales
```

**Step 4. The alert.**

**`resources/alert.yml`**

*YAML · Not executed here*

```yaml
resources:
  alerts:
    gold_freshness:
      display_name: KiranaKart gold is stale
      query_text: >-
        SELECT timestampdiff(MINUTE, MAX(_ingested_at), current_timestamp()) AS age_minutes
        FROM ${var.catalog}.bronze.orders_raw
      warehouse_id: ${var.warehouse_id}
      evaluation:
        comparison_operator: GREATER_THAN
        empty_result_state: TRIGGERED
        source:
          name: age_minutes
        threshold:
          value:
            double_value: 1560            # 26 hours: one daily run plus a reserve of two hours
        notification:
          notify_on_ok: true
          subscriptions:
            - user_email: ${var.notify}
      schedule:
        quartz_cron_schedule: "0 0 * * * ?"
        timezone_id: Asia/Kolkata
```

The alert looks at the *data*, not at the job. It also fires if the job is paused, deleted or never started. A failure notification of a job cannot do that.

**Step 5. The AI feature.** Support tickets need a topic, so that they reach the right team. Before you use a model, build two things: a labelled set and a simple baseline.

**`src/kirana/tickets.py`**

*Python · Tested with pytest*

```python
"""24 labelled support tickets (the evaluation set) and a keyword baseline."""
LABELS = {
    "late_delivery": "The order arrives late or has not arrived",
    "missing_item": "An item is missing, wrong or damaged",
    "refund": "Money back, double payment or a payment that failed",
    "app_problem": "Login, crash, or an error in the app",
}
TICKETS = [
    ("My order is 40 minutes late", "late_delivery"), ("Where is the rider? It said 10 minutes", "late_delivery"),
    ("Still waiting since 7 pm", "late_delivery"), ("Delivery took over an hour", "late_delivery"),
    ("The map shows the rider is not moving", "late_delivery"), ("Order not arrived, guests are here", "late_delivery"),
    ("Eggs were broken", "missing_item"), ("I paid for paneer but it was not in the bag", "missing_item"),
    ("You sent brown bread, I ordered white", "missing_item"), ("One milk packet is missing", "missing_item"),
    ("Bananas are completely black", "missing_item"), ("Only 2 of 3 colas came", "missing_item"),
    ("Charged twice for the same order", "refund"), ("Please refund my cancelled order", "refund"),
    ("UPI payment failed but money is gone", "refund"), ("When do I get my money back?", "refund"),
    ("Refund shows 0 rupees", "refund"), ("Amount debited, order not placed", "refund"),
    ("App crashes when I open the cart", "app_problem"), ("OTP never comes", "app_problem"),
    ("Cannot change my address in the profile", "app_problem"), ("Login says unknown error", "app_problem"),
    ("Search does not show anything", "app_problem"), ("The pay button is grey", "app_problem"),
]


def keyword_baseline(text: str) -> str:
    t = text.lower()
    for label, words in {"refund": ("refund", "charged", "money", "debited"), "app_problem": ("app", "login", "otp", "button", "error"),
                         "missing_item": ("missing", "broken", "not in the bag", "sent"), "late_delivery": ("late", "waiting", "rider", "arrived")}.items():
        if any(w in t for w in words):
            return label
    return "late_delivery"
```

**`src/kirana/evaluate.py`**

*Python · Tested with pytest*

```python
"""Accuracy and recall for a classifier. Works for keyword rules and for a language model."""
from collections import Counter


def evaluate(expected: list[str], predicted: list[str]) -> dict:
    if len(expected) != len(predicted) or not expected:
        raise ValueError("expected and predicted must have the same length and must not be empty")
    total, hit = Counter(expected), Counter(e for e, p in zip(expected, predicted) if e == p)
    return {"n": len(expected), "accuracy": round(sum(hit.values()) / len(expected), 3),
            "recall": {label: round(hit[label] / n, 2) for label, n in sorted(total.items())},
            "errors": [(i, e, p) for i, (e, p) in enumerate(zip(expected, predicted)) if e != p]}
```

The keyword baseline reaches an accuracy of **0.833** on these 24 tickets (20 correct). It finds only 67% of `missing_item` and of `app_problem`. This is the number that a language model must beat to justify its cost. The keywords were written by a person who knew the tickets, so the baseline is flattered. With real tickets it would be lower.

**`src/notebooks/evaluate_tickets.py`**

*Python · Not executed here*

```python
# Databricks notebook source
# Measures the ticket classifier on the labelled set and keeps the result with its version.
import json, os, sys
sys.path.append(os.path.abspath(".."))
from kirana.evaluate import evaluate
from kirana.tickets import LABELS, TICKETS, keyword_baseline

dbutils.widgets.text("catalog", "kirana_dev")
c, version = dbutils.widgets.get("catalog"), "labels-v1"
df = spark.createDataFrame([(i, t, l) for i, (t, l) in enumerate(TICKETS)], "id INT, body STRING, label STRING")
labels = json.dumps(LABELS).replace("'", "''")
pred = df.selectExpr("id", "label", f"""ai_classify(body, '{labels}', map('version', '2.1',
        'instructions', 'Support tickets of an Indian grocery delivery app')):response[0].value::string AS predicted""")
rows = pred.orderBy("id").collect()
model = evaluate([r.label for r in rows], [r.predicted for r in rows])
base = evaluate([l for _, l in TICKETS], [keyword_baseline(t) for t, _ in TICKETS])
print("baseline", base["accuracy"], "| model", model["accuracy"], model["recall"])
for i, want, got in model["errors"]:
    print("  wrong:", TICKETS[i][0], "| expected", want, "| got", got)
(spark.createDataFrame([(version, model["n"], model["accuracy"], base["accuracy"], json.dumps(model["recall"]))],
                       "version STRING, n INT, accuracy DOUBLE, baseline DOUBLE, recall STRING")
    .selectExpr("*", "current_timestamp() AS evaluated_at").write.mode("append").saveAsTable(f"{c}.governance.ticket_evaluations"))
assert model["accuracy"] > base["accuracy"], "the model is not better than keywords: do not deploy it"
```

Read the result with care. With 24 examples, one ticket is 4 percentage points. A difference of one or two tickets proves nothing. For a real decision you need a few hundred tickets that a second person has labelled, from a period that nobody used for writing the instructions.

**Done when:** a test user sees `[REDACTED]`; the comparison query of the metric view returns no row; and you can say the accuracy of the model *and* of the baseline.

## Break it on purpose

These six experiments are worth more in an interview than the rest of the project, because they give you real stories. For each one, write down the symptom, how you found the cause, the repair and the prevention.

| # | Do this | What you should see | Repair |
|---|---|---|---|
| 1 | Delete the bronze table of milestone 1 but keep the checkpoint | Zero rows, no error from Auto Loader | Delete both and run again |
| 2 | Load day 5, then day 2 | The gate fails for app events: late events were dropped | Rebuild `silver.app_events` from bronze in the order of time, or a longer watermark for the backfill |
| 3 | Add a field `coupon` to one order file | `_rescued_data` is filled, and nothing breaks | Add the column to the schema and fill it for old rows from `_rescued_data` |
| 4 | Change `amount >= 0` to `amount >= 100` and refresh | New orders follow the new rule and old ones do not | A decision: full refresh of silver, or a start date for the rule. Bronze makes both possible |
| 5 | Delete 30 orders from `silver.orders` by hand, if the table allows it | The gate fails for silver and gold | Restore with time travel or a full refresh of silver. Then ask why a person had the right to do this |
| 6 | Run the job twice at the same time | The second run waits or is skipped, because `max_concurrent_runs` is 1 | Nothing to repair. Explain what would happen without the limit |

**An exercise in erasure.** Customer 7 asks for deletion. Delete them from `bronze.customer_changes_raw`, `silver.customers` and `silver.customers_scd2`, and decide what happens to their orders. Then run `REORG TABLE ... APPLY (PURGE)` and `VACUUM`, and check the landing files too. Write down where the person would come back from if you forgot one place. (Answer: from the landing files, at the next full rebuild.)

## CI/CD

The GitHub workflow from Day 23 works without changes: `pytest` for each pull request, `bundle validate` and `bundle deploy -t prod` after the merge. Two additions make it complete:

1. After the deployment to dev, run `databricks bundle run kirana_daily -t dev --params run_date=2026-11-01`. The quality gate is then your integration test.
2. Protect the production environment with an approval.

## Cost

Measure, do not guess. After seven runs, wait a day until the billing tables are complete, and then run:

*SQL · Not executed here*

```sql
SELECT u.billing_origin_product, u.usage_date,
       round(sum(u.usage_quantity), 2) AS dbus,
       round(sum(u.usage_quantity * p.pricing.default), 2) AS list_cost
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON u.cloud = p.cloud AND u.sku_name = p.sku_name
 AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_end_time <= p.price_end_time)
WHERE u.usage_metadata.dlt_pipeline_id = '<pipeline-id>' OR u.usage_metadata.job_id = '<job-id>'
GROUP BY ALL ORDER BY u.usage_date;
```

Then calculate one sentence for the interview: "A daily run costs X at list price. If the volume grows 100 times, I expect Y, because…". With data this small, starting the compute dominates the cost, so it will not grow by a factor of 100. Say so.

## Final acceptance checklist

- [ ] `pytest` is green on a fresh clone.
- [ ] `bundle deploy` creates everything in an empty catalog after `01_setup.sql`.
- [ ] Seven days are loaded, and the gate shows seven times OK.
- [ ] A second run for any day changes no number.
- [ ] The test user sees no email address.
- [ ] The metric view, the gold table and the dashboard show ₹1,782,404.
- [ ] The alert has fired once, because you paused the job.
- [ ] Accuracy of the model and of the baseline are stored in `governance.ticket_evaluations`.
- [ ] Four of the six experiments are documented.
- [ ] The README names the limits: generated data, small volume, one person.

## The interview versions

Replace the parts in angle brackets with your own measurements. Never say a number that you have not measured.

### Two minutes

> "To learn Databricks properly, I built a lakehouse for a fictional quick-commerce company. The question of the business is simple: how much did each store deliver yesterday, and can I trust the number?
>
> Order files, customer changes and app events arrive in a bronze layer that never changes. A declarative pipeline checks them, sends bad rows to quarantine with the reason, and builds the history of customer cities with AUTO CDC. Gold tables and one metric view serve the dashboard. A job runs it daily, and a bundle deploys it to two environments.
>
> The hardest part was trust. My first version looked correct, but I could not prove it. So the generator now writes a manifest with the expected numbers, and a quality gate compares every layer with it. When I loaded an old day after a newer one, this gate showed that my watermark had silently dropped the late events. The pipeline itself had been green.
>
> It processes 3,500 orders, and all 42 planted bad rows end in quarantine. It is a learning project with a small volume. If I built it again, I would put the gate before publishing instead of after it, so that a wrong number never reaches the dashboard."

### Ten minutes

**Problem and requirements (1 minute).** "The company delivers groceries from stores in four cities. Three groups use the data: operations looks at delivery times, finance needs a revenue that never changes without an explanation, and support wants tickets with the right team. The numbers must be ready at 7 in the morning. Freshness within minutes was not required, so I chose a daily triggered pipeline. This is the first decision that saves money."

**Architecture (2 minutes).** "Bronze is append-only and protected against a full refresh, because it is my only way to repair everything else. Silver has typed data. The quality rules are one Python dictionary, which the pipeline, the unit tests and the quarantine reasons share. Gold consists of materialized views, because corrections must reach the revenue. I considered streaming tables for gold. They would be cheaper for a large volume, but they do not correct old results."

*Draw while you speak: sources, three layers, consumers, and a line for the manifest.*

**CDC and history (2 minutes).** "Customers change their city, and reports need the city at the time of the order. The events arrive out of order and sometimes twice. First I wrote a MERGE by hand. It works for one change per customer and batch, but a late event damages the history. AUTO CDC sorts by a sequence column and inserts late events in the right place. I keep the history without name and email, so an erasure request does not touch it. Orders join the version with a start before or at the order time and an end after it. The end is exclusive. With BETWEEN, an order exactly at the change would count twice. A unit test checks that the join neither loses nor multiplies orders."

**A failure and its recovery (2 minutes).** "I loaded day 5 before day 2. Everything was green, but the gate reported fewer app events than expected. The cause was the watermark: after day 5, the engine considers events from day 2 as too late. The raw data was still complete in bronze, so I rebuilt this one table in the order of time. My lesson: a watermark is a business decision about losing data, and a green pipeline says nothing about completeness. Since then I count what goes in and what comes out."

**Governance and CI/CD (1 minute).** "Email and name have a tag, and one policy on the catalog masks everything with this tag. New tables are protected without extra work. The tests run on each pull request without a workspace, in about a minute. The deployment uses a service principal with federated identity, so no secret is stored in the repository."

**Cost (1 minute).** "A daily run costs <X> at list price; I took it from the billing system table. Most of it is start-up. The most expensive mistake in the project was <your own example>. For 100 times the volume, I would check clustering and file sizes first."

**What I would do differently (1 minute).** "Three things. The gate should run before publishing. The ticket classifier has <accuracy> against 83% for simple keywords, but 24 examples are too few to decide, so I would first collect real labelled tickets. And I did not test disaster recovery. With more time, I would deploy the bundle to a second region and measure how long it takes."

### Questions you will get

| Question | Direction of the answer |
|---|---|
| "Is 3,500 orders not a toy?" | "Yes. The volume shows nothing about performance. For that I used the generator with 50 million rows on Day 6 and compared plans. The project shows correctness and operation." |
| "Why not dbt?" | "Good choice if the team already works in SQL and dbt. I wanted CDC, streaming and quarantine in one tool. With dbt I would keep ingestion separate." |
| "What does the gate do if the source has no manifest?" | "Then I compare with history: row count per weekday, share of null values, sums from the source system. Weaker, but useful." |
| "What if two teams need different definitions of revenue?" | "Then two measures with two names in the metric view, both documented. Not two tables with the same name." |
| "What did you use AI for in this project?" | Answer truthfully, and be ready to explain every line. |

**Sources:** [Bundle resources](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/resources), [Pipelines in bundles](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/pipelines-tutorial), [ai_classify](https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/functions/ai_classify), [Event Hubs in pipelines](https://learn.microsoft.com/en-us/azure/databricks/ldp/event-hubs), [Kafka authentication](https://learn.microsoft.com/en-us/azure/databricks/connect/streaming/kafka/authentication), [ABAC policies](https://learn.microsoft.com/en-us/azure/databricks/data-governance/unity-catalog/abac/policies)
