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
