import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from awsglue.job import Job
from pyspark.sql.functions import (
    col, to_timestamp, to_date, date_format,
    coalesce, lit
)

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

BASE = "s3://retailx-dhruv-data-2026/"
SOURCE = BASE + "source/"
OUTPUT = BASE + "gold/fact_sales/"

# Read all normal October daily sales CSV files
sales = spark.read.option("header", True).csv(
    SOURCE + "sales_2026-10-*.csv"
)

# Transform data
fact_sales = sales.select(
    col("transaction_id"),
    to_date(to_timestamp(col("transaction_ts"))).alias("full_date"),
    col("store_id"),
    col("customer_id"),
    col("product_id"),
    col("channel").alias("channel_name"),
    col("payment_method"),
    col("quantity").cast("int"),
    col("unit_price").cast("double"),
    col("gross_amount").cast("double"),
    col("discount_pct").cast("double"),
    col("net_amount").cast("double")
)

# Save Gold fact table
fact_sales.write.mode("overwrite").parquet(OUTPUT)

print("FACT_SALES created successfully")
print("Total records:", fact_sales.count())

job.commit()
