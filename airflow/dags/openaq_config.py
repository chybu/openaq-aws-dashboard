API_LAMBDA_FUNCTION_NAME = "call-aq-api-and-ingest-to-s3"
BILLING_LAMBDA_FUNCTION_NAME = "air-quality-billing-metrics"

OPENAQ_ISO = "AU"

CONVERT_GLUE_JOB_NAME = "jsonl-to-parquet-incremental-processor"
CLEAN_TO_REDSHIFT_GLUE_JOB_NAME = "openaq-clean-to-redshift-staging"

METRICS_CRAWLER_NAMES = [
    "aq-glue-metrics-crawler",
    "aq-lambda-metrics-crawler",
    "billing-data-crawler",
]

DBT_PROJECT_DIR = "/opt/airflow/dbt/air_quality"
DBT_PROFILES_DIR = "/home/airflow/.dbt"
