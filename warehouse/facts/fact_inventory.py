import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from awsglue.job import Job
from pyspark.sql.functions import col, to_timestamp, to_date

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

BASE = "s3://retailx-dhruv-data-2026/source/"
OUTPUT = "s3://retailx-dhruv-data-2026/gold/fact_inventory/"

inventory = spark.read.option("header", True).csv(
    BASE + "inventory_movements.csv"
)

fact_inventory = inventory.select(
    col("movement_id"),
    to_date(to_timestamp(col("movement_ts"))).alias("movement_date"),
    col("store_id"),
    col("product_id"),
    col("movement_type"),
    col("quantity_delta").cast("int"),
    col("reference_id")
)

fact_inventory.write.mode("overwrite").parquet(OUTPUT)

print("FACT_INVENTORY created successfully")
print("Total records:", fact_inventory.count())

job.commit()
