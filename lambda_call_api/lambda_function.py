import json
import os
from datetime import datetime, timezone

import boto3

from config import configure_logger, get_required_env
from config import get_api_config
from call_api import call_external_api
from s3_writer import upload_to_s3
from aws_secrets import get_api_credentials
from metrics_writer import write_lambda_metrics_to_s3


logger = configure_logger()


def build_metrics(
    context,
    status,
    started_at,
    records_by_dataset=None,
    s3_locations=None,
    error_message=None,
):
    finished_at = datetime.now(timezone.utc)
    records_by_dataset = records_by_dataset or {}
    function_name = os.environ.get(
        "AWS_LAMBDA_FUNCTION_NAME",
        "lambda-aq-ingestion",
    )

    return {
        "metric_service": "lambda",
        "lambda_function_name": function_name,
        "request_id": getattr(context, "aws_request_id", "local-run"),
        "status": status,
        "records_processed": sum(records_by_dataset.values()),
        "records_by_dataset": records_by_dataset,
        "s3_locations": s3_locations or {},
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_seconds": (finished_at - started_at).total_seconds(),
        "error_message": error_message,
    }


def write_metrics_if_configured(s3_client, metrics):
    metrics_s3_path = os.environ.get("METRICS_S3_PATH")

    if not metrics_s3_path:
        return None

    return write_lambda_metrics_to_s3(s3_client, metrics_s3_path, metrics)


def get_event_iso(event):
    if not isinstance(event, dict):
        raise KeyError("iso")

    iso = event.get("iso") or event.get("ISO")

    if not iso:
        raise KeyError("iso")

    return iso


def lambda_handler(event, context):
    """
    Main Lambda handler function.
    """
    started_at = datetime.now(timezone.utc)
    s3_client = boto3.client("s3")

    try:
        secret_name = get_required_env("SECRET_NAME")
        bucket_name = get_required_env("S3_BUCKET_NAME")
        s3_prefix = None
        try:
            s3_prefix = get_required_env("S3_PREFIX")
        except KeyError:
            pass

        secrets_client = boto3.client("secretsmanager")

        credentials = get_api_credentials(secrets_client, secret_name, logger)

        api_config = get_api_config(get_event_iso(event))
        api_data = call_external_api(credentials, logger, api_config)

        s3_keys = upload_to_s3(s3_client, bucket_name, api_data, s3_prefix, logger)

        records_by_dataset = {
            dataset: len(records)
            for dataset, records in api_data.items()
            if isinstance(records, list)
        }
        records_processed = sum(records_by_dataset.values())
        s3_locations = {
            dataset: f"s3://{bucket_name}/{s3_key}"
            for dataset, s3_key in s3_keys.items()
        }
        metrics = build_metrics(
            context,
            "SUCCESS",
            started_at,
            records_by_dataset=records_by_dataset,
            s3_locations=s3_locations,
        )
        write_metrics_if_configured(s3_client, metrics)

        return {
            "statusCode": 200,
            "body": json.dumps(
                {
                    "message": "Data successfully ingested",
                    "s3_locations": s3_locations,
                    "records_processed": records_processed,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            ),
        }

    except KeyError as e:
        error_msg = f"Missing required environment variable: {str(e)}"
        logger.error(error_msg)
        try:
            metrics = build_metrics(context, "FAILED", started_at, error_message=error_msg)
            write_metrics_if_configured(s3_client, metrics)
        except Exception as metrics_error:
            logger.error(f"Failed to write Lambda metrics to S3: {str(metrics_error)}")
        return {
            "statusCode": 500,
            "body": json.dumps(
                {
                    "error": error_msg,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            ),
        }
    except Exception as e:
        logger.error(f"Error in lambda_handler: {str(e)}")
        try:
            metrics = build_metrics(context, "FAILED", started_at, error_message=str(e))
            write_metrics_if_configured(s3_client, metrics)
        except Exception as metrics_error:
            logger.error(f"Failed to write Lambda metrics to S3: {str(metrics_error)}")
        return {
            "statusCode": 500,
            "body": json.dumps(
                {
                    "error": str(e),
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            ),
        }
