
# Deployment Guide

## Resource order

1. Create private S3 bucket and prefixes.
2. Upload original inputs and prepare Bronze snapshot.
3. Configure IAM service roles and policies.
4. Upload approved PySpark script and dependencies.
5. Create Glue job and Catalog databases.
6. Configure Athena workgroup.
7. Create Standard Step Functions workflow.
8. Create Lambda with environment variables.
9. Configure restricted S3 ready-marker notification.
10. Enable CloudWatch logging.

Replace PROJECT_BUCKET and AWS_ACCOUNT_ID placeholders
with authorized deployment values before applying templates.

## Execution
Verify all 38 source files against ingestion audit.
Upload raw/_ready/supplied-202610.ready.json once.
Lambda starts Step Functions using a deterministic batch name.
Step Functions waits for Glue completion.

Current automation supports the supplied October batch.
Gold integration and future batch publication remain pending.

Do not upload the ready marker before the full Bronze
snapshot has been independently verified.
