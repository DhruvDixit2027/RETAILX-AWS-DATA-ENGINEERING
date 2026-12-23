
# AWS Glue Deployment

Job: retailx-bronze-to-silver

- Glue version: 5.0
- Language: Python / PySpark
- Worker type: G.1X
- Workers: 2
- Timeout: 20 minutes
- Maximum concurrent runs: 1
- Job bookmarks: Disabled
- Batch: supplied-202610

## Initial execution evidence
Status: SUCCEEDED
Execution duration: 160 seconds

## Databases
- retailx_silver_db: Original AWS Silver output
- retailx_silver_local_db: Local fallback snapshot
- retailx_dwh: Gold warehouse database

Original committed snapshot preserved.
The local fallback is not claimed as an AWS Glue run.

Current configuration exported under
aws/configurations/glue_job.json.
