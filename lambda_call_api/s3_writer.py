import json
import os
from datetime import datetime, timezone


def build_base_prefix(timestamp, s3_prefix):
    timestamp_prefix = (
        f"{timestamp.year}/{timestamp.month:02d}/{timestamp.day:02d}/"
        f"{timestamp.hour:02d}/{timestamp.minute:02d}/{timestamp.second:02d}"
    )

    return f"{s3_prefix}/{timestamp_prefix}" if s3_prefix else timestamp_prefix


def records_to_jsonl(records):
    jsonl_data = "\n".join(json.dumps(record, default=str) for record in records)

    if jsonl_data:
        jsonl_data += "\n"

    return jsonl_data


def upload_to_s3(s3_client, bucket_name, data, s3_prefix, logger):
    """
    Upload processed data to S3 bucket as separate JSONL files.
    """
    try:
        timestamp = datetime.now(timezone.utc)
        base_prefix = build_base_prefix(timestamp, s3_prefix)

        dataset_filenames = {
            "locations": "location.jsonl",
            "sensors": "sensor.jsonl",
            "measurements": "measurement.jsonl",
        }

        uploaded_keys = {}

        for dataset_name, filename in dataset_filenames.items():
            records = data.get(dataset_name, [])
            s3_key = f"{base_prefix}/{filename}"

            s3_client.put_object(
                Bucket=bucket_name,
                Key=s3_key,
                Body=records_to_jsonl(records),
                ContentType="application/x-ndjson",
                Metadata={
                    "source": os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "lambda-aq-ingestion"),
                    "dataset": dataset_name,
                    "record-count": str(len(records)),
                    "timestamp": timestamp.isoformat(),
                },
            )

            uploaded_keys[dataset_name] = s3_key
        return uploaded_keys

    except Exception as e:
        logger.error(f"Error uploading to S3: {str(e)}")
        raise
