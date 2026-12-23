
# RetailX AWS Architecture

## Data flow

Source files -> S3 Raw -> S3 Bronze
-> Glue PySpark -> Silver and Quarantine
-> Gold Warehouse -> Glue Catalog -> Athena

## Planned automation

S3 Batch Ready Event -> Lambda
-> Step Functions -> Glue Jobs
-> Reconciliation -> Gold -> CloudWatch

## Completed
- AWS basic service access checks
- S3 infrastructure and ingestion
- IAM roles
- Glue job initial execution
- Silver Catalog and Athena workgroup
- Local fallback Silver integration
- Silver record count verification

## Pending
- Gold warehouse integration
- Lambda and Step Functions execution
- CloudWatch monitoring configuration
- Controlled failure and recovery tests
- End-to-end automation and rerun evidence

AWS account and bucket identifiers are parameterized
in exported configurations.
