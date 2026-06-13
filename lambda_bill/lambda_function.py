import json
import os
from datetime import date, datetime, timedelta, timezone

import boto3


def parse_s3_uri(s3_uri):
    if not s3_uri.startswith("s3://"):
        raise ValueError(f"Invalid S3 URI: {s3_uri}")

    path = s3_uri[5:]
    bucket, _, key = path.partition("/")

    if not bucket:
        raise ValueError(f"Invalid S3 URI bucket: {s3_uri}")

    return bucket, key.rstrip("/")


def month_to_date_period(today):
    start = today.replace(day=1)
    end = today

    if end <= start:
        end = today + timedelta(days=1)

    return start.isoformat(), end.isoformat()


def get_billing_period():
    today = datetime.now(timezone.utc).date()
    default_start, default_end = month_to_date_period(today)

    return (
        os.environ.get("BILLING_START_DATE", default_start),
        os.environ.get("BILLING_END_DATE", default_end),
    )


def decimal_amount(cost_metric):
    return float(cost_metric.get("Amount", "0"))


def metric_amount(metrics, metric_name):
    return decimal_amount(metrics.get(metric_name, {}))


def metric_currency(metrics):
    for metric in metrics.values():
        unit = metric.get("Unit")

        if unit:
            return unit

    return "USD"


def build_cost_row(
    cost_scope,
    service_name,
    metrics,
    period_start,
    period_end,
    estimated,
    collected_at,
    request_id,
):
    return {
        "metric_service": "billing",
        "billing_source": "cost_explorer",
        "cost_scope": cost_scope,
        "service_name": service_name,
        "unblended_cost": metric_amount(metrics, "UnblendedCost"),
        "amortized_cost": metric_amount(metrics, "AmortizedCost"),
        "net_unblended_cost": metric_amount(metrics, "NetUnblendedCost"),
        "currency": metric_currency(metrics),
        "billing_period_start": period_start,
        "billing_period_end": period_end,
        "granularity": "DAILY",
        "estimated": estimated,
        "collected_at": collected_at,
        "request_id": request_id,
    }


def build_cost_rows(response, collected_at, request_id):
    rows = []

    for result in response.get("ResultsByTime", []):
        period_start = result["TimePeriod"]["Start"]
        period_end = result["TimePeriod"]["End"]
        estimated = result.get("Estimated", False)

        rows.append(
            build_cost_row(
                "total",
                "All services",
                result.get("Total", {}),
                period_start,
                period_end,
                estimated,
                collected_at,
                request_id,
            )
        )

        for group in result.get("Groups", []):
            service_name = group.get("Keys", ["Unknown"])[0]

            rows.append(
                build_cost_row(
                    "service",
                    service_name,
                    group.get("Metrics", {}),
                    period_start,
                    period_end,
                    estimated,
                    collected_at,
                    request_id,
                )
            )

    return rows


def write_rows_to_s3(s3_client, billing_s3_path, rows, collected_date, request_id):
    bucket, key_prefix = parse_s3_uri(billing_s3_path)
    metrics_key = f"report_date={collected_date}/{request_id}.jsonl"
    s3_key = f"{key_prefix}/{metrics_key}" if key_prefix else metrics_key
    body = "\n".join(json.dumps(row, default=str) for row in rows) + "\n"

    s3_client.put_object(
        Bucket=bucket,
        Key=s3_key,
        Body=body,
        ContentType="application/x-ndjson",
    )

    return f"s3://{bucket}/{s3_key}"


def write_lambda_metric_to_s3(
    s3_client,
    metrics_s3_path,
    metric,
    collected_date,
    request_id,
):
    bucket, key_prefix = parse_s3_uri(metrics_s3_path)
    metrics_key = (
        f"service=lambda/function_name={metric['lambda_function_name']}/"
        f"run_date={collected_date}/{request_id}.json"
    )
    s3_key = f"{key_prefix}/{metrics_key}" if key_prefix else metrics_key

    s3_client.put_object(
        Bucket=bucket,
        Key=s3_key,
        Body=json.dumps(metric, default=str),
        ContentType="application/json",
    )

    return f"s3://{bucket}/{s3_key}"


def build_lambda_metric(
    context,
    status,
    started_at,
    rows_written=0,
    billing_s3_location=None,
    error_message=None,
):
    finished_at = datetime.now(timezone.utc)

    return {
        "metric_service": "lambda",
        "lambda_function_name": os.environ.get(
            "AWS_LAMBDA_FUNCTION_NAME",
            "air-quality-billing-data",
        ),
        "request_id": getattr(context, "aws_request_id", "local-run"),
        "status": status,
        "billing_rows_written": rows_written,
        "billing_s3_location": billing_s3_location,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_seconds": (finished_at - started_at).total_seconds(),
        "error_message": error_message,
    }


def write_metric_if_configured(s3_client, metric, collected_date, request_id):
    metrics_s3_path = os.environ.get("METRICS_S3_PATH")

    if not metrics_s3_path:
        return None

    return write_lambda_metric_to_s3(
        s3_client,
        metrics_s3_path,
        metric,
        collected_date,
        request_id,
    )


def lambda_handler(event, context):
    billing_s3_path = os.environ["BILLING_DATA_S3_PATH"]
    started_at = datetime.now(timezone.utc)
    collected_at = datetime.now(timezone.utc).isoformat()
    collected_date = date.fromisoformat(collected_at[:10]).isoformat()
    request_id = getattr(context, "aws_request_id", "local-run")
    s3_client = boto3.client("s3")

    try:
        start_date, end_date = get_billing_period()
        cost_explorer = boto3.client("ce", region_name="us-east-1")
        response = cost_explorer.get_cost_and_usage(
            TimePeriod={
                "Start": start_date,
                "End": end_date,
            },
            Granularity="DAILY",
            Metrics=["UnblendedCost", "AmortizedCost", "NetUnblendedCost"],
            GroupBy=[
                {
                    "Type": "DIMENSION",
                    "Key": "SERVICE",
                }
            ],
        )

        rows = build_cost_rows(response, collected_at, request_id)
        output_path = write_rows_to_s3(
            s3_client,
            billing_s3_path,
            rows,
            collected_date,
            request_id,
        )
        metric = build_lambda_metric(
            context,
            "SUCCESS",
            started_at,
            rows_written=len(rows),
            billing_s3_location=output_path,
        )
        write_metric_if_configured(s3_client, metric, collected_date, request_id)

        return {
            "statusCode": 200,
            "body": json.dumps(
                {
                    "message": "Billing data written",
                    "billing_period_start": start_date,
                    "billing_period_end": end_date,
                    "rows_written": len(rows),
                    "s3_location": output_path,
                }
            ),
        }
    except Exception as error:
        metric = build_lambda_metric(
            context,
            "FAILED",
            started_at,
            error_message=str(error),
        )
        write_metric_if_configured(s3_client, metric, collected_date, request_id)
        raise
