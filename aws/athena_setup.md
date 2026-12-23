
# Athena Setup

Workgroup: retailx_analytics_wg

- Engine version: 3 at initial verification
- Query results encrypted using SSE-S3
- CloudWatch metrics enabled
- Per-query scan cutoff: 1 GiB

## Verification query

SELECT COUNT(*)
FROM retailx_silver_local_db.silver_sales;

Actual result: 299055

All eight local Silver datasets were queried
successfully. Total accepted records: 382715.

Current workgroup configuration is exported under
aws/configurations/athena_workgroup.json.
