import json
import time

import boto3
from botocore.config import Config


FAILED_GLUE_STATES = {"FAILED", "STOPPED", "TIMEOUT", "ERROR"}


def invoke_lambda(function_name, payload=None, read_timeout=900):
    lambda_client = boto3.client(
        "lambda",
        config=Config(
            connect_timeout=10,
            read_timeout=read_timeout,
            retries={"max_attempts": 0},
        ),
    )

    response = lambda_client.invoke(
        FunctionName=function_name,
        InvocationType="RequestResponse",
        Payload=json.dumps(payload or {}).encode("utf-8"),
    )
    response_payload = response["Payload"].read().decode("utf-8")

    print({
        "status_code": response.get("StatusCode"),
        "function_error": response.get("FunctionError"),
        "payload": response_payload,
    })

    if response.get("FunctionError"):
        raise RuntimeError(f"Lambda failed: {response_payload}")


def run_glue_job(job_name, poll_seconds=30):
    glue = boto3.client("glue")
    job_run_id = glue.start_job_run(JobName=job_name)["JobRunId"]

    print({
        "message": "Started Glue job",
        "job_name": job_name,
        "job_run_id": job_run_id,
    })

    while True:
        response = glue.get_job_run(
            JobName=job_name,
            RunId=job_run_id,
            PredecessorsIncluded=False,
        )
        state = response["JobRun"]["JobRunState"]

        print({
            "job_name": job_name,
            "job_run_id": job_run_id,
            "state": state,
        })

        if state == "SUCCEEDED":
            return

        if state in FAILED_GLUE_STATES:
            error_message = response["JobRun"].get("ErrorMessage")
            raise RuntimeError(
                f"Glue job {job_name} failed with state {state}: {error_message}"
            )

        time.sleep(poll_seconds)


def run_crawler(crawler_name, poll_seconds=30):
    glue = boto3.client("glue")

    glue.start_crawler(Name=crawler_name)
    print({
        "message": "Started Glue crawler",
        "crawler_name": crawler_name,
    })

    while True:
        response = glue.get_crawler(Name=crawler_name)
        state = response["Crawler"]["State"]

        print({
            "crawler_name": crawler_name,
            "state": state,
        })

        if state == "READY":
            last_crawl = response["Crawler"].get("LastCrawl", {})
            status = last_crawl.get("Status")

            if status == "FAILED":
                error_message = last_crawl.get("ErrorMessage")
                raise RuntimeError(
                    f"Glue crawler {crawler_name} failed: {error_message}"
                )

            return

        time.sleep(poll_seconds)
