import boto3
import json
import os
import logging
from urllib.parse import unquote_plus

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sfn = boto3.client("stepfunctions")

STATE_MACHINE_ARN = os.environ["STATE_MACHINE_ARN"]
BUCKET = os.environ["PROJECT_BUCKET"]
BATCH_ID = "supplied-202610"
READY_KEY = f"raw/_ready/{BATCH_ID}.ready.json"


def lambda_handler(event, context):
    results = []

    for record in event.get("Records", []):
        if not record.get("eventName", "").startswith("ObjectCreated:"):
            continue

        bucket = record["s3"]["bucket"]["name"]
        key = unquote_plus(record["s3"]["object"]["key"])

        if bucket != BUCKET or key != READY_KEY:
            logger.info("Ignoring non-ready object")
            continue

        try:
            response = sfn.start_execution(
                stateMachineArn=STATE_MACHINE_ARN,
                name=f"batch-{BATCH_ID}",
                input=json.dumps({"batch_id": BATCH_ID})
            )

            logger.info("Workflow accepted: %s", response["executionArn"])
            results.append({
                "status": "ACCEPTED",
                "execution_arn": response["executionArn"]
            })

        except sfn.exceptions.ExecutionAlreadyExists:
            logger.info("Duplicate batch execution suppressed")
            results.append({"status": "ALREADY_EXISTS"})

    return {"results": results}
