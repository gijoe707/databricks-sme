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
