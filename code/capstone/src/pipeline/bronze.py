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
