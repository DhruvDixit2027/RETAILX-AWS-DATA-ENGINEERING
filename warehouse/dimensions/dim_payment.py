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

OUTPUT = "s3://retailx-dhruv-data-2026/gold/dim_payment/"

payments = [
    Row(payment_key=1, payment_method="UPI"),
    Row(payment_key=2, payment_method="Card"),
    Row(payment_key=3, payment_method="Cash"),
    Row(payment_key=4, payment_method="NetBanking")
]

dim_payment = spark.createDataFrame(payments)

dim_payment.write.mode("overwrite").parquet(OUTPUT)

print("DIM_PAYMENT created:", dim_payment.count())

job.commit()
