from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("RetailX-DIM-CUSTOMER") \
    .getOrCreate()

INPUT_PATH = "s3://retailx-dhruv-data-2026/source/customers.csv"
OUTPUT_PATH = "s3://retailx-dhruv-data-2026/gold/dim_customer/"

customers = spark.read.option("header", True).csv(INPUT_PATH)

dim_customer = customers.select(
    col("customer_id"),
    col("customer_name"),
    col("city"),
    col("segment"),
    col("signup_date"),
    col("email")
)

dim_customer.write.mode("overwrite").parquet(OUTPUT_PATH)

print("DIM_CUSTOMER created successfully")
print("Total records:", dim_customer.count())
