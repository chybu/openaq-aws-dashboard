import sys
import json
import boto3
import logging
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import *
from datetime import datetime, timezone


logger = logging.getLogger()
logger.setLevel(logging.ERROR)


def parse_s3_uri(s3_uri):
    """
    Split an s3://bucket/key URI into bucket and key prefix parts.
    """
    if not s3_uri.startswith("s3://"):
        raise ValueError(f"Invalid S3 URI: {s3_uri}")

    path = s3_uri[5:]
    bucket, _, key = path.partition("/")

    if not bucket:
        raise ValueError(f"Invalid S3 URI bucket: {s3_uri}")

    return bucket, key.rstrip("/")


def write_metrics_to_s3(metrics_s3_path, metrics):
    """
    Write one structured metrics JSON object to the metrics S3 prefix.
    """
    bucket, key_prefix = parse_s3_uri(metrics_s3_path)
    job_name = metrics["glue_job_name"]
    dataset = metrics["dataset_name"]
    run_date = metrics["started_at"][:10]
    job_run_id = metrics["job_run_id"]
    metrics_key = (
        f"job_name={job_name}/dataset={dataset}/"
        f"run_date={run_date}/{job_run_id}.json"
    )
    s3_key = f"{key_prefix}/{metrics_key}" if key_prefix else metrics_key

    boto3.client("s3").put_object(
        Bucket=bucket,
        Key=s3_key,
        Body=json.dumps(metrics, default=str),
        ContentType="application/json"
    )

    return f"s3://{bucket}/{s3_key}"


def quote_identifier(identifier):
    """
    Quote a Spark SQL identifier so catalog, namespace, and table names are safe.
    """
    return f"`{identifier.replace('`', '``')}`"


def build_table_identifier(catalog, namespace, table_name):
    """
    Build a fully qualified Iceberg table name: catalog.namespace.table.
    """
    return ".".join(
        quote_identifier(part)
        for part in [catalog, namespace, table_name]
    )


def list_dataset_files(raw_s3_path, filename):
    """
    Find raw JSONL files with the requested dataset filename under the raw S3 path.
    """
    bucket, key_prefix = parse_s3_uri(raw_s3_path)
    s3_client = boto3.client("s3")
    paginator = s3_client.get_paginator("list_objects_v2")
    paths = []

    for page in paginator.paginate(Bucket=bucket, Prefix=key_prefix):
        for item in page.get("Contents", []):
            key = item["Key"]

            if key.endswith(f"/{filename}") or key == filename:
                paths.append(f"s3://{bucket}/{key}")

    return paths


def ensure_iceberg_table(df, table_identifier, catalog, namespace):
    """
    Create the Iceberg namespace and table if they do not already exist.
    """
    namespace_identifier = ".".join(
        quote_identifier(part)
        for part in [catalog, namespace]
    )

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace_identifier}")

    if not iceberg_table_exists(table_identifier):
        df.limit(0).writeTo(table_identifier) \
            .using("iceberg") \
            .create()


def iceberg_table_exists(table_identifier):
    """
    Return whether the target Iceberg table can be loaded by Spark.
    """
    try:
        spark.table(table_identifier).limit(1).count()
        return True
    except Exception:
        return False


def filter_existing_records(df, table_identifier, key_columns):
    """
    Keep only rows whose natural key does not already exist in the target table.
    """
    if not iceberg_table_exists(table_identifier):
        return df

    missing_columns = [
        column for column in key_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Cannot de-duplicate {table_identifier}; "
            f"missing key column(s): {missing_columns}"
        )

    existing_keys = spark.table(table_identifier) \
                         .select(*key_columns) \
                         .dropDuplicates()

    return df.join(existing_keys, key_columns, "left_anti")


def build_metrics(dataset, target_table, records_read, records_written, status, error_message=None):
    """
    Build the per-dataset metrics payload that is written to S3 for QuickSight.
    """
    finished_at = datetime.now(timezone.utc)
    duration_seconds = (finished_at - started_at).total_seconds()

    return {
        "metric_service": "glue",
        "glue_job_name": args["JOB_NAME"],
        "job_run_id": args.get("JOB_RUN_ID") or sc.applicationId or "local-run",
        "dataset_name": dataset,
        "status": status,
        "raw_s3_path": RAW_S3_PATH,
        "target_table": target_table,
        "records_read": records_read,
        "records_written": records_written,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_seconds": duration_seconds,
        "error_message": error_message
    }

# Initialize Glue context and job
args = getResolvedOptions(
    sys.argv,
    [
        'JOB_NAME',
        'RAW_S3_PATH',
        'ICEBERG_CATALOG',
        'ICEBERG_NAMESPACE',
        'ICEBERG_LOCATION_TABLE',
        'ICEBERG_SENSOR_TABLE',
        'ICEBERG_MEASUREMENT_TABLE',
        'METRICS_S3_PATH'
    ]
)
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Configuration from Glue job parameters
RAW_S3_PATH = args["RAW_S3_PATH"]
ICEBERG_CATALOG = args["ICEBERG_CATALOG"]
ICEBERG_NAMESPACE = args["ICEBERG_NAMESPACE"]
METRICS_S3_PATH = args["METRICS_S3_PATH"]

DATASETS = [
    {
        "name": "location",
        "filename": "location.jsonl",
        "table": args["ICEBERG_LOCATION_TABLE"],
        "transformation_ctx": "datasource_location_jsonl",
        "key_columns": ["location_id"],
    },
    {
        "name": "sensor",
        "filename": "sensor.jsonl",
        "table": args["ICEBERG_SENSOR_TABLE"],
        "transformation_ctx": "datasource_sensor_jsonl",
        "key_columns": ["location_id", "sensor_id"],
    },
    {
        "name": "measurement",
        "filename": "measurement.jsonl",
        "table": args["ICEBERG_MEASUREMENT_TABLE"],
        "transformation_ctx": "datasource_measurement_jsonl",
        "key_columns": ["location_id", "sensor_id", "datetime_utc"],
    },
]

started_at = datetime.now(timezone.utc)


def process_dataset(dataset_config):
    """
    Read one dataset's JSONL files, append them to its Iceberg table, and log metrics.
    """
    dataset_name = dataset_config["name"]
    filename = dataset_config["filename"]
    target_table = build_table_identifier(
        ICEBERG_CATALOG,
        ICEBERG_NAMESPACE,
        dataset_config["table"]
    )
    key_columns = dataset_config["key_columns"]

    dataset_paths = list_dataset_files(RAW_S3_PATH, filename)

    if not dataset_paths:
        metrics = build_metrics(dataset_name, target_table, 0, 0, "SUCCESS")
        write_metrics_to_s3(METRICS_S3_PATH, metrics)
        return 0, 0

    datasource = glueContext.create_dynamic_frame.from_options(
        connection_type="s3",
        connection_options={
            "paths": dataset_paths,
            "groupFiles": "inPartition"
        },
        format="json",
        transformation_ctx=dataset_config["transformation_ctx"]
    )

    records_read = datasource.count()

    if records_read == 0:
        metrics = build_metrics(dataset_name, target_table, 0, 0, "SUCCESS")
        write_metrics_to_s3(METRICS_S3_PATH, metrics)
        return 0, 0

    df = datasource.toDF()
    df_with_metadata = df.withColumn("processing_timestamp", current_timestamp())

    ensure_iceberg_table(df_with_metadata, target_table, ICEBERG_CATALOG, ICEBERG_NAMESPACE)
    new_records_df = filter_existing_records(df_with_metadata, target_table, key_columns)
    records_written = new_records_df.count()

    if records_written > 0:
        new_records_df.writeTo(target_table).append()

    metrics = build_metrics(
        dataset_name,
        target_table,
        records_read,
        records_written,
        "SUCCESS"
    )
    write_metrics_to_s3(METRICS_S3_PATH, metrics)

    return records_read, records_written

try:
    total_read = 0
    total_written = 0

    for dataset_config in DATASETS:
        records_read, records_written = process_dataset(dataset_config)
        total_read += records_read
        total_written += records_written

except Exception as e:
    logger.error(f"Error in Glue job: {str(e)}")
    try:
        metrics = build_metrics("job", "multiple", 0, 0, "FAILED", str(e))
        write_metrics_to_s3(METRICS_S3_PATH, metrics)
    except Exception as metrics_error:
        logger.error(f"Failed to write metrics to S3: {str(metrics_error)}")
    raise e

finally:
    # Commit job to update bookmark state
    job.commit()
