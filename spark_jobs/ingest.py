from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit
from datetime import datetime

spark = SparkSession.builder \
    .appName("Lakehouse Ingest") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

BASE = "/opt/data"

# --- Ingest orders CSV → Bronze ---
orders = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(f"{BASE}/raw/orders.csv")

# Add metadata columns - standard Bronze practice
orders = orders \
    .withColumn("_ingested_at", current_timestamp()) \
    .withColumn("_source", lit("orders.csv"))

orders.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{BASE}/lake/bronze/orders")

print(f"✓ Bronze orders: {orders.count()} rows")

# --- Ingest users JSON → Bronze ---
users = spark.read \
    .option("multiline", "true") \
    .json(f"{BASE}/raw/users.json")

users = users \
    .withColumn("_ingested_at", current_timestamp()) \
    .withColumn("_source", lit("users.json"))

users.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{BASE}/lake/bronze/users")

print(f"✓ Bronze users: {users.count()} rows")

spark.stop()