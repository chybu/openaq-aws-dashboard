import json


def parse_s3_uri(s3_uri):
    if not s3_uri.startswith("s3://"):
        raise ValueError(f"Invalid S3 URI: {s3_uri}")

    path = s3_uri[5:]
    bucket, _, key = path.partition("/")

    if not bucket:
        raise ValueError(f"Invalid S3 URI bucket: {s3_uri}")

    return bucket, key.rstrip("/")


def write_lambda_metrics_to_s3(s3_client, metrics_s3_path, metrics):
    bucket, key_prefix = parse_s3_uri(metrics_s3_path)

    function_name = metrics["lambda_function_name"]
    run_date = metrics["started_at"][:10]
    request_id = metrics["request_id"]
    metrics_key = (
        f"service=lambda/function_name={function_name}/"
        f"run_date={run_date}/{request_id}.json"
    )
    s3_key = f"{key_prefix}/{metrics_key}" if key_prefix else metrics_key

    s3_client.put_object(
        Bucket=bucket,
        Key=s3_key,
        Body=json.dumps(metrics, default=str),
        ContentType="application/json",
    )

    return f"s3://{bucket}/{s3_key}"
