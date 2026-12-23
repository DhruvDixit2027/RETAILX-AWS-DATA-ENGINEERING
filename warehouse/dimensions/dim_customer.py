
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, row_number
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("RetailX-DIM-CUSTOMER") \
    .getOrCreate()

INPUT_PATH = "s3://retailx-dhruv-data-2026/source/customers.csv"
OUTPUT_PATH = "s3://retailx-dhruv-data-2026/gold/dim_customer/"

# Read customer source
customers = spark.read.option("header", True).csv(INPUT_PATH)

# Assign stable keys for the same source dataset
window_spec = Window.orderBy(col("customer_id"))

dim_customer = customers.select(
    col("customer_id"),
    col("customer_name"),
    col("city"),
    col("segment"),
    col("signup_date"),
    col("email")
).withColumn(
    "customer_key",
    (row_number().over(window_spec)).cast("int")
)

# Add Unknown Customer record (key = 0)
unknown_customer = spark.createDataFrame(
    [("UNKNOWN", "Unknown Customer", "Unknown",
      "Unknown", None, None, 0)],
    ["customer_id", "customer_name", "city", "segment",
     "signup_date", "email", "customer_key"]
)

dim_customer = dim_customer.unionByName(unknown_customer)

# Write Gold dimension
dim_customer.write.mode("overwrite").parquet(OUTPUT_PATH)

print("DIM_CUSTOMER created successfully")
print("Total records:", dim_customer.count())

spark.stop()
