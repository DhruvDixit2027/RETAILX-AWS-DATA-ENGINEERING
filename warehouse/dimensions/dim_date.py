
import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql import functions as F


# 1. Read AWS Glue job parameters
args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "START_DATE", "END_DATE", "OUTPUT_PATH"]
)

START_DATE = args["START_DATE"]
END_DATE = args["END_DATE"]
OUTPUT_PATH = args["OUTPUT_PATH"]


# 2. Initialize Spark and Glue
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session


# 3. Generate calendar dates
date_df = spark.sql(f"""
    SELECT explode(
        sequence(
            to_date('{START_DATE}'),
            to_date('{END_DATE}'),
            interval 1 day
        )
    ) AS full_date
""")


# 4. Build Date Dimension
dim_date = (
    date_df
    .withColumn(
        "date_key",
        F.date_format("full_date", "yyyyMMdd").cast("integer")
    )
    .withColumn("day", F.dayofmonth("full_date"))
    .withColumn("day_name", F.date_format("full_date", "EEEE"))
    .withColumn("month", F.month("full_date"))
    .withColumn("month_name", F.date_format("full_date", "MMMM"))
    .withColumn("quarter", F.quarter("full_date"))
    .withColumn("year", F.year("full_date"))
    .withColumn("week_of_year", F.weekofyear("full_date"))
    .withColumn(
        "is_weekend",
        F.dayofweek("full_date").isin(1, 7)
    )
    .select(
        "date_key",
        "full_date",
        "day",
        "day_name",
        "month",
        "month_name",
        "quarter",
        "year",
        "week_of_year",
        "is_weekend"
    )
)


# 5. Save Gold Dimension as Parquet
(
    dim_date
    .write
    .mode("overwrite")
    .format("parquet")
    .save(OUTPUT_PATH)
)


# 6. Display execution summary
print("DIM_DATE created successfully")
print("Total records:", dim_date.count())
print("Output location:", OUTPUT_PATH)

dim_date.show(10, truncate=False)
