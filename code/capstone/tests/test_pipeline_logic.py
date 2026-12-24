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
