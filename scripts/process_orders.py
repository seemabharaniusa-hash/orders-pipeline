from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StringType, StructField, StructType

project = Path(__file__).resolve().parents[1]
lake = project / "data" / "lake"

schema = StructType([
    StructField("event_id", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", StringType()),
    StructField("order_ts", StringType()),
    StructField("quantity", StringType()),
    StructField("unit_price", StringType()),
    StructField("city", StringType()),
    StructField("payment_method", StringType()),
    StructField("order_status", StringType()),
])

spark = (
    SparkSession.builder
    .appName("OrdersPipeline")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Read the orders already stored in Kafka.
kafka_orders = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

orders = (
    kafka_orders
    .select(from_json(col("value").cast("string"), schema).alias("order"))
    .select("order.*")
    .dropDuplicates(["event_id"])
)

# Save the parsed input to the raw area of the data lake.
orders.write.mode("overwrite").parquet(str(lake / "raw"))

# Register orders so we can transform them with Spark SQL.
orders.createOrReplaceTempView("orders")

clean_orders = spark.sql("""
    SELECT
        event_id,
        order_id,
        customer_id,
        product_id,
        to_timestamp(order_ts) AS order_ts,
        CAST(quantity AS INT) AS quantity,
        CAST(unit_price AS DOUBLE) AS unit_price,
        CAST(quantity AS INT) * CAST(unit_price AS DOUBLE) AS revenue,
        city,
        payment_method,
        order_status
    FROM orders
    WHERE CAST(quantity AS INT) > 0
      AND CAST(unit_price AS DOUBLE) > 0
""")

clean_orders.write.mode("overwrite").parquet(str(lake / "clean"))

print(f"Read {orders.count()} unique orders from Kafka")
print(f"Saved {clean_orders.count()} valid orders to the data lake")
print(f"Parquet files are in: {lake}")

spark.stop()