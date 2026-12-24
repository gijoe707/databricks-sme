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
