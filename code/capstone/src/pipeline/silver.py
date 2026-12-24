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
