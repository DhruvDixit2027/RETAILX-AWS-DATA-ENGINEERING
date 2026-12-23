
# RetailX AWS Architecture

## Verified Silver workflow

Source files -> S3 Raw -> S3 Bronze
-> Glue PySpark -> Silver and Quarantine -> Athena

Verified batch-ready marker -> S3 Event -> Lambda
-> Step Functions -> Glue ETL -> Committed Silver output

CloudWatch monitoring configured.

## Current limitation
Automation is restricted to the supplied October batch.
Gold processing, reconciliation gate, future batch support
and actual schema variation testing are not automated yet.

## Planned final flow
Verified Silver -> Gold warehouse -> Glue Catalog -> Athena
