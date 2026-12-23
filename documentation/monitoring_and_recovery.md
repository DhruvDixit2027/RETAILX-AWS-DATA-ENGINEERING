
# Monitoring and Recovery

## Monitoring
- Lambda: /aws/lambda/retailx_s3_etl_trigger
- Step Functions: /aws/vendedlogs/states/retailx_daily_etl_workflow
- Glue: Job run details and CloudWatch logs
- Project Lambda and Step Functions log retention: 7 days
- Step Functions execution payload logging: disabled

## Recovery procedure
1. Inspect workflow error and Glue run status.
2. Check script, dependency paths and IAM permissions.
3. Restore the approved configuration.
4. Verify no existing job is running.
5. Retry deliberately using a unique recovery execution name.
6. Compare commit manifests and Athena counts.

Do not delete committed snapshots during recovery.

## Verified tests
- Glue deployment recovery
- Manual Step Functions execution
- Invalid batch rejection
- S3-triggered Silver workflow
- CloudWatch failure event logging

Duplicate invocation and commit evidence are recorded
in automation_test_results.json.

Actual schema variation and Gold integration tests remain pending.
