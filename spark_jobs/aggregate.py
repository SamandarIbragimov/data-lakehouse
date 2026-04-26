from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum, round, avg

spark = SparkSession.builder \
    .appName("Lakehouse Aggregate") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

BASE = "/opt/data"

silver = spark.read.format("delta").load(f"{BASE}/lake/silver/orders_enriched")

# --- Gold table 1: revenue by product ---
revenue_by_product = silver \
    .groupBy("product") \
    .agg(
        count("order_id").alias("total_orders"),
        sum(col("price") * col("quantity")).alias("total_revenue"),
        avg("price").alias("avg_price")
    ) \
    .withColumn("total_revenue", round(col("total_revenue"), 2)) \
    .withColumn("avg_price",     round(col("avg_price"), 2)) \
    .orderBy(col("total_revenue").desc())

revenue_by_product.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{BASE}/lake/gold/revenue_by_product")

print("✓ Gold revenue_by_product:")
revenue_by_product.show()

# --- Gold table 2: revenue by country ---
revenue_by_country = silver \
    .groupBy("country") \
    .agg(
        count("order_id").alias("total_orders"),
        sum(col("price") * col("quantity")).alias("total_revenue")
    ) \
    .withColumn("total_revenue", round(col("total_revenue"), 2)) \
    .orderBy(col("total_revenue").desc())

revenue_by_country.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{BASE}/lake/gold/revenue_by_country")

print("✓ Gold revenue_by_country:")
revenue_by_country.show()

spark.stop()