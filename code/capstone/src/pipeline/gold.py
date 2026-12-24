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
