import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from awsglue.job import Job
from pyspark.sql.functions import monotonically_increasing_id

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

INPUT = "s3://retailx-dhruv-data-2026/source/stores.csv"
OUTPUT = "s3://retailx-dhruv-data-2026/gold/dim_store/"

stores = spark.read.option("header", True).csv(INPUT)

dim_store = stores.select(
    "store_id",
    "store_name",
    "city",
    "region",
    "open_date"
)

dim_store.write.mode("overwrite").parquet(OUTPUT)

print("DIM_STORE created successfully")
print("Total records:", dim_store.count())

job.commit()
