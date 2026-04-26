from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, upper, to_timestamp

spark = SparkSession.builder \
    .appName("Lakehouse Transform") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

BASE = "/opt/data"

# --- Read Bronze ---
orders = spark.read.format("delta").load(f"{BASE}/lake/bronze/orders")
users  = spark.read.format("delta").load(f"{BASE}/lake/bronze/users")

# --- Clean orders ---
orders_clean = orders \
    .filter(col("order_id").isNotNull()) \
    .filter(col("price") > 0) \
    .withColumn("product", trim(upper(col("product")))) \
    .withColumn("ordered_at", to_timestamp(col("ordered_at"))) \
    .drop("_ingested_at", "_source")   # drop Bronze metadata

# --- Clean users ---
users_clean = users \
    .filter(col("user_id").isNotNull()) \
    .filter(col("email").contains("@")) \
    .withColumn("name", trim(col("name"))) \
    .drop("_ingested_at", "_source")

# --- Join orders + users into Silver ---
silver = orders_clean.join(users_clean, on="user_id", how="left")

silver.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{BASE}/lake/silver/orders_enriched")

print(f"✓ Silver orders_enriched: {silver.count()} rows")

spark.stop()