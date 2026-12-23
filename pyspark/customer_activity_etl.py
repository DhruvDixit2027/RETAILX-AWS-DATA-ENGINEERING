"""Dataset-specific entry point for the shared ETL runner."""
from common_validation import read_bronze, validate, classify

def transform(spark, path, batch_id, ingestion_timestamp, references=None, dataset="customer_activity"):
    return classify(validate(read_bronze(spark, path, dataset, batch_id, ingestion_timestamp), dataset, references), dataset)
