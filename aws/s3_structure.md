
# RetailX S3 Infrastructure

Region: ap-southeast-2

## Folder structure
- raw/: Original source files
- bronze/: Source datasets organized by subject
- curated/silver/: Accepted Parquet records
- curated/quarantine/: Rejected and duplicate records
- curated/reports/: Reconciliation reports
- curated/commits/: Successful cloud commit manifests
- gold/: Business warehouse
- scripts/: Glue ETL scripts
- temp/: Temporary processing files
- logs/: Operational evidence
- reports/: Ingestion and Athena query results

## Verified ingestion
- 38 source files uploaded.
- 38 Bronze files verified.
- Raw and Bronze size/ETag comparison passed.
- Original source data preserved.
- Local fallback snapshot uploaded separately.

Security configuration is recorded in
configurations/s3_security.json.
