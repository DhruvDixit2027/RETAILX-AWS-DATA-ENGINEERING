import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from awsglue.job import Job
from pyspark.sql.functions import lit, to_date

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

BASE = "s3://retailx-dhruv-data-2026/source/"
OUTPUT = "s3://retailx-dhruv-data-2026/gold/dim_product/"

products = spark.read.option("header", True).csv(BASE + "products.csv")
updates = spark.read.option("header", True).csv(BASE + "products_update_20261016.csv")

old_products = products.withColumn(
    "effective_start_date", to_date(lit("2026-10-01"))
).withColumn(
    "effective_end_date", to_date(lit("2026-10-15"))
).withColumn(
    "is_current", lit(False)
)

new_products = updates.withColumn(
    "effective_start_date", to_date(lit("2026-10-16"))
).withColumn(
    "effective_end_date", lit(None).cast("date")
).withColumn(
    "is_current", lit(True)
)

dim_product = old_products.unionByName(new_products)

dim_product.write.mode("overwrite").parquet(OUTPUT)

print("DIM_PRODUCT created")
print("Total records:", dim_product.count())

job.commit()
