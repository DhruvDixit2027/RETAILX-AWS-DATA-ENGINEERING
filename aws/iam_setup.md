
# IAM Setup

## Glue Role
RetailX_Glue_Service_Role

Provides ETL access to project S3 paths,
Glue services and operational logging.

## Lambda Role
RetailX_Lambda_Service_Role

Provides basic execution logging and permission
to start the intended Step Functions workflow.

## Step Functions Role
RetailX_StepFunctions_Service_Role

Provides Glue job orchestration permissions
with a regional restriction.

Policies and trust relationships are exported
under aws/policies/.

Managed policy attachments are recorded in
aws/configurations/iam_roles.json.

Further least-privilege review is required
before production deployment.

No access keys are required in source code.
