import json
import boto3
import logging

logger = logging.getLogger()
logger.setLevel(logging.INFO)

glue = boto3.client("glue")

GLUE_JOB_NAME = "stock-csv-to-parquet"

def lambda_handler(event, context):

    # 1️⃣ Read S3 event
    record = event["Records"][0]
    bucket = record["s3"]["bucket"]["name"]
    key = record["s3"]["object"]["key"]

    logger.info(f"Uploaded file: {key}")

    # 2️⃣ Trigger only for correct path
    if not key.startswith("raw/stock/") or not key.endswith(".csv"):
        logger.info("File does not match trigger conditions")
        return {"statusCode": 200}

    # 3️⃣ Check if Glue job already running
    runs = glue.get_job_runs(
        JobName=GLUE_JOB_NAME,
        MaxResults=5
    )["JobRuns"]

    for run in runs:
        if run["JobRunState"] in ["RUNNING", "STARTING"]:
            # ✅ ADD LOG HERE
            logger.info("Glue job already running. Safe exit.")
            return {
                "statusCode": 200,
                "body": "Glue job already running"
            }

    # 4️⃣ Start Glue job
    response = glue.start_job_run(JobName=GLUE_JOB_NAME)

    logger.info(f"Started Glue job: {response['JobRunId']}")

    return {
        "statusCode": 200,
        "body": "Glue job started successfully"
    }

