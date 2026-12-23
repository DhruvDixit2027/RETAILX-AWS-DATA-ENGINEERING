import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.utils import getResolvedOptions
from awsglue.job import Job
from pyspark.sql import Row

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

OUTPUT = "s3://retailx-dhruv-data-2026/gold/dim_channel/"

channels = [
    Row(channel_key=1, channel_name="Store"),
    Row(channel_key=2, channel_name="Web"),
    Row(channel_key=3, channel_name="Mobile")
]

dim_channel = spark.createDataFrame(channels)

dim_channel.write.mode("overwrite").parquet(OUTPUT)

print("DIM_CHANNEL created:", dim_channel.count())

job.commit()
