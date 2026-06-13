import sys
import json
import boto3
import logging
from datetime import datetime, timezone
from botocore.exceptions import ClientError

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql.functions import (
    col,
    coalesce,
    date_trunc,
    dayofmonth,
    get_json_object,
    hour,
    lit,
    lower,
    month,
    regexp_replace,
    to_date,
    to_timestamp,
    trim,
    when,
    year,
    max as spark_max,
)
from pyspark.sql.types import StructType


logger = logging.getLogger()
logger.setLevel(logging.ERROR)


args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "ICEBERG_CATALOG",
        "ICEBERG_NAMESPACE",
        "ICEBERG_LOCATION_TABLE",
        "ICEBERG_SENSOR_TABLE",
        "ICEBERG_MEASUREMENT_TABLE",
        "REDSHIFT_CONNECTION_NAME",
        "REDSHIFT_DATABASE",
        "REDSHIFT_SCHEMA",
        "REDSHIFT_TMP_DIR",
        "REDSHIFT_WATERMARK_S3_PATH",
        "METRICS_S3_PATH",
    ],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(glueContext)
job.init(args["JOB_NAME"], args)


ICEBERG_CATALOG = args["ICEBERG_CATALOG"]
ICEBERG_NAMESPACE = args["ICEBERG_NAMESPACE"]
REDSHIFT_CONNECTION_NAME = args["REDSHIFT_CONNECTION_NAME"]
REDSHIFT_DATABASE = args["REDSHIFT_DATABASE"]
REDSHIFT_SCHEMA = args["REDSHIFT_SCHEMA"]
REDSHIFT_TMP_DIR = args["REDSHIFT_TMP_DIR"]
REDSHIFT_WATERMARK_S3_PATH = args["REDSHIFT_WATERMARK_S3_PATH"]
METRICS_S3_PATH = args["METRICS_S3_PATH"]
started_at = datetime.now(timezone.utc)


def parse_s3_uri(s3_uri):
    if not s3_uri.startswith("s3://"):
        raise ValueError(f"Invalid S3 URI: {s3_uri}")

    path = s3_uri[5:]
    bucket, _, key = path.partition("/")

    if not bucket:
        raise ValueError(f"Invalid S3 URI bucket: {s3_uri}")

    return bucket, key.rstrip("/")


def write_metrics_to_s3(metrics):
    bucket, key_prefix = parse_s3_uri(METRICS_S3_PATH)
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
        ContentType="application/json",
    )

    return f"s3://{bucket}/{s3_key}"


def load_watermarks():
    bucket, key = parse_s3_uri(REDSHIFT_WATERMARK_S3_PATH)

    try:
        response = boto3.client("s3").get_object(Bucket=bucket, Key=key)
    except ClientError as error:
        error_code = error.response.get("Error", {}).get("Code")

        if error_code in ("NoSuchKey", "404"):
            return {}

        raise

    body = response["Body"].read().decode("utf-8").strip()

    if not body:
        return {}

    return json.loads(body)


def write_watermarks(watermarks):
    bucket, key = parse_s3_uri(REDSHIFT_WATERMARK_S3_PATH)

    boto3.client("s3").put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(watermarks, indent=2, sort_keys=True),
        ContentType="application/json",
    )


def format_watermark(value):
    if value is None:
        return None

    if isinstance(value, str):
        return value

    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)

    return value.isoformat().replace("+00:00", "Z")


def parse_watermark(value):
    if not value:
        return None

    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)

    return parsed


def read_redshift_watermark(table_name):
    watermarks = load_watermarks()

    return parse_watermark(watermarks.get(table_name))


def update_redshift_watermark(table_name, df, records_written):
    if records_written == 0:
        return

    rows = (
        df
        .agg(spark_max("processing_timestamp").alias("max_processing_timestamp"))
        .collect()
    )

    if not rows or rows[0]["max_processing_timestamp"] is None:
        return

    watermarks = load_watermarks()
    watermarks[table_name] = format_watermark(rows[0]["max_processing_timestamp"])
    write_watermarks(watermarks)


def build_metrics(
    dataset,
    source_table,
    target_table,
    source_records_read,
    records_after_watermark,
    records_written,
    watermark,
    status,
    error_message=None,
):
    finished_at = datetime.now(timezone.utc)
    duration_seconds = (finished_at - started_at).total_seconds()

    return {
        "metric_service": "glue",
        "glue_job_name": args["JOB_NAME"],
        "job_run_id": args.get("JOB_RUN_ID") or sc.applicationId or "local-run",
        "dataset_name": dataset,
        "status": status,
        "source_table": source_table,
        "target_table": target_table,
        "redshift_database": REDSHIFT_DATABASE,
        "redshift_schema": REDSHIFT_SCHEMA,
        "redshift_watermark": watermark,
        "source_records_read": source_records_read,
        "records_after_watermark": records_after_watermark,
        "records_written": records_written,
        "started_at": started_at.isoformat(),
        "finished_at": finished_at.isoformat(),
        "duration_seconds": duration_seconds,
        "error_message": error_message,
    }


def quote_spark_identifier(identifier):
    return f"`{identifier.replace('`', '``')}`"


def build_iceberg_identifier(namespace, table_name):
    return ".".join(
        quote_spark_identifier(part)
        for part in [ICEBERG_CATALOG, namespace, table_name]
    )


def build_redshift_table(table_name):
    return f"{REDSHIFT_SCHEMA}.{table_name}"


def quote_redshift_identifier(identifier):
    return f'"{identifier.replace(chr(34), chr(34) + chr(34))}"'


def build_redshift_table_sql(table_name):
    return ".".join(
        quote_redshift_identifier(part)
        for part in [REDSHIFT_SCHEMA, table_name]
    )


def clean_string(column):
    cleaned = trim(column.cast("string"))
    normalized = lower(cleaned)

    return when(
        cleaned.isNull()
        | (cleaned == "")
        | normalized.isin("n/a", "null", "(empty value)"),
        lit(None),
    ).otherwise(cleaned)


def parse_utc_timestamp(column):
    return to_timestamp(column)


def parse_local_wall_clock_timestamp(column):
    no_timezone_suffix = regexp_replace(
        column.cast("string"),
        r"(Z|[+-]\d{2}:?\d{2})$",
        "",
    )

    return to_timestamp(no_timezone_suffix)


def nested_field(df, parent, child):
    if parent not in df.columns:
        return lit(None)

    field = df.schema[parent]

    if isinstance(field.dataType, StructType):
        return col(parent).getField(child)

    return get_json_object(col(parent).cast("string"), f"$.{child}")


def valid_coordinate(latitude_column, longitude_column):
    valid = (
        latitude_column.between(-90, 90)
        & longitude_column.between(-180, 180)
    )

    return coalesce(valid, lit(False))


def clean_location(df):
    latitude = col("latitude").cast("double")
    longitude = col("longitude").cast("double")

    return df.select(
        col("location_id").cast("bigint").alias("location_id"),
        clean_string(col("name")).alias("location_name"),
        clean_string(col("locality")).alias("locality"),
        clean_string(col("timezone")).alias("timezone"),
        col("country_id").cast("bigint").alias("country_id"),
        clean_string(col("country_code")).alias("country_code"),
        clean_string(col("country_name")).alias("country_name"),
        latitude.alias("latitude"),
        longitude.alias("longitude"),
        valid_coordinate(latitude, longitude).alias("is_valid_coordinate"),
        col("is_mobile").cast("boolean").alias("is_mobile"),
        col("is_monitor").cast("boolean").alias("is_monitor"),
        col("provider_id").cast("bigint").alias("provider_id"),
        clean_string(col("provider_name")).alias("provider_name"),
        col("owner_id").cast("bigint").alias("owner_id"),
        clean_string(col("owner_name")).alias("owner_name"),
        parse_utc_timestamp(nested_field(df, "datetime_first", "utc")).alias("datetime_first_utc"),
        parse_local_wall_clock_timestamp(nested_field(df, "datetime_first", "local")).alias("datetime_first_local"),
        parse_utc_timestamp(nested_field(df, "datetime_last", "utc")).alias("datetime_last_utc"),
        parse_local_wall_clock_timestamp(nested_field(df, "datetime_last", "local")).alias("datetime_last_local"),
        to_timestamp(col("processing_timestamp")).alias("processing_timestamp"),
    )


def parameter_group(parameter_name_column):
    return (
        when(parameter_name_column.isin("pm25", "pm10"), lit("particulate"))
        .when(parameter_name_column.isin("co", "no2", "o3", "so2"), lit("gas"))
        .when(
            parameter_name_column.isin(
                "temperature",
                "humidity",
                "relativehumidity",
                "pressure",
            ),
            lit("weather"),
        )
        .otherwise(lit("other"))
    )


def clean_sensor(df):
    parameter_name = lower(clean_string(col("parameter_name")))

    return df.select(
        col("location_id").cast("bigint").alias("location_id"),
        col("sensor_id").cast("bigint").alias("sensor_id"),
        clean_string(col("sensor_name")).alias("sensor_name"),
        col("parameter_id").cast("bigint").alias("parameter_id"),
        parameter_name.alias("parameter_name"),
        clean_string(col("parameter_units")).alias("parameter_units"),
        clean_string(col("parameter_display_name")).alias("parameter_display_name"),
        parameter_group(parameter_name).alias("parameter_group"),
        to_timestamp(col("processing_timestamp")).alias("processing_timestamp"),
    )


def measurement_invalid_reason(datetime_utc, value_raw):
    return (
        when(datetime_utc.isNull(), lit("missing_datetime"))
        .when(value_raw.isNull(), lit("null_value"))
        .when(value_raw == -999, lit("sentinel_negative_999"))
        .when(value_raw < 0, lit("negative_value"))
        .otherwise(lit(None))
    )


def clean_measurement(df):
    datetime_utc = parse_utc_timestamp(col("datetime_utc"))
    datetime_local = parse_local_wall_clock_timestamp(col("datetime_local"))
    value_raw = col("value").cast("double")
    latitude = col("latitude").cast("double")
    longitude = col("longitude").cast("double")
    invalid_reason = measurement_invalid_reason(datetime_utc, value_raw)

    return df.select(
        col("location_id").cast("bigint").alias("location_id"),
        col("sensor_id").cast("bigint").alias("sensor_id"),
        datetime_utc.alias("datetime_utc"),
        datetime_local.alias("datetime_local"),
        to_date(datetime_utc).alias("measurement_date"),
        date_trunc("hour", datetime_utc).alias("measurement_hour"),
        year(datetime_utc).cast("smallint").alias("year"),
        month(datetime_utc).cast("smallint").alias("month"),
        dayofmonth(datetime_utc).cast("smallint").alias("day"),
        hour(datetime_utc).cast("smallint").alias("hour"),
        value_raw.alias("value_raw"),
        when(value_raw == -999, lit(None)).otherwise(value_raw).alias("value_clean"),
        invalid_reason.isNull().alias("is_valid_measurement"),
        invalid_reason.alias("invalid_reason"),
        latitude.alias("latitude"),
        longitude.alias("longitude"),
        valid_coordinate(latitude, longitude).alias("is_valid_coordinate"),
        to_timestamp(col("processing_timestamp")).alias("processing_timestamp"),
    )


def filter_new_records(df, watermark, table_name):
    source_timestamp = to_timestamp(col("processing_timestamp"))

    if watermark is None:
        return df

    return df.filter(source_timestamp > lit(watermark))


def write_to_redshift(df, table_name):
    target_table = build_redshift_table(table_name)
    dynamic_frame = DynamicFrame.fromDF(df, glueContext, f"{table_name}_dynamic_frame")

    records_to_write = df.count()

    if records_to_write == 0:
        return 0

    glueContext.write_dynamic_frame.from_jdbc_conf(
        frame=dynamic_frame,
        catalog_connection=REDSHIFT_CONNECTION_NAME,
        connection_options={
            "database": REDSHIFT_DATABASE,
            "dbtable": target_table,
        },
        redshift_tmp_dir=REDSHIFT_TMP_DIR,
        transformation_ctx=f"write_{table_name}_to_redshift",
    )

    return records_to_write


def process_table(dataset, source_namespace, source_table_name, target_table_name, cleaner):
    source_identifier = build_iceberg_identifier(source_namespace, source_table_name)
    target_table = build_redshift_table(target_table_name)

    try:
        source_df = spark.table(source_identifier)
        source_records_read = source_df.count()

        watermark = read_redshift_watermark(target_table_name)
        new_source_df = filter_new_records(source_df, watermark, target_table_name)
        records_after_watermark = new_source_df.count()
        cleaned_df = cleaner(new_source_df)
        records_written = write_to_redshift(cleaned_df, target_table_name)
        update_redshift_watermark(target_table_name, cleaned_df, records_written)

        metrics = build_metrics(
            dataset,
            source_identifier,
            target_table,
            source_records_read,
            records_after_watermark,
            records_written,
            watermark,
            "SUCCESS",
        )
        write_metrics_to_s3(metrics)

        return source_records_read, records_written
    except Exception as error:
        metrics = build_metrics(
            dataset,
            source_identifier,
            target_table,
            0,
            0,
            0,
            None,
            "FAILED",
            str(error),
        )
        write_metrics_to_s3(metrics)
        raise


try:
    process_table(
        "location",
        ICEBERG_NAMESPACE,
        args["ICEBERG_LOCATION_TABLE"],
        "stg_location",
        clean_location,
    )
    process_table(
        "sensor",
        ICEBERG_NAMESPACE,
        args["ICEBERG_SENSOR_TABLE"],
        "stg_sensor",
        clean_sensor,
    )
    process_table(
        "measurement",
        ICEBERG_NAMESPACE,
        args["ICEBERG_MEASUREMENT_TABLE"],
        "stg_measurement",
        clean_measurement,
    )
except Exception as error:
    logger.error(f"Clean staging load failed: {str(error)}")
    raise
finally:
    job.commit()
