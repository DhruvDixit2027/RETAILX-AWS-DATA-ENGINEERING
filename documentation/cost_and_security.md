
# Cost and Security

## Security
- Private S3 bucket, public access blocked
- SSE-S3 encryption and versioning
- Separate Glue, Lambda and Step Functions IAM roles
- Restricted Lambda invocation from project bucket
- Credentials excluded from source code
- Customer records excluded from public GitHub
- Further production least-privilege review required

## Cost controls
- Glue: 2 G.1X workers and 20-minute timeout
- Maximum concurrent Glue runs: 1
- Athena per-query scan limit: 1 GiB
- Project Lambda and Step Functions logs: 7-day retention
- Trigger only a verified batch-ready marker
- No additional Redshift or Bedrock resources required

## Billing
Budget access check recorded in automation_test_results.json.
Account owner must confirm project budget and alert recipients.

## Cleanup plan
After submission and team approval:
- Remove only the project S3 event notification rule.
- Stop any active workflows or Glue jobs.
- Remove unused project jobs, functions and state machines.
- Remove project Catalog metadata and dedicated roles.
- Archive required evidence.
- Remove project data and object versions only after approval.
- Never remove shared AWS resources.
