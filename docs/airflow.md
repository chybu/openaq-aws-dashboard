# Airflow Orchestration

Apache Airflow runs locally in Docker and orchestrates AWS services through `boto3`. Every DAG currently has `schedule=None`, `catchup=False`, and must be triggered manually or through the Airflow API.

## Main Air-Quality Pipeline

The `openaq_air_quality_pipeline` DAG runs these tasks in sequence:

1. `ingest_api_data` invokes the OpenAQ ingestion Lambda with the configured ISO code.
2. `convert_jsonl_to_parquet` starts the raw-to-Iceberg Glue job and polls until it succeeds or fails.
3. `load_parquet_to_redshift` starts the clean-to-Redshift Glue job and polls until it succeeds or fails.
4. `dbt_redshift_transform` runs `dbt debug`, `dbt run`, and `dbt test` against Redshift.

The two Glue task IDs retain their original Parquet wording. The conversion job actually writes Apache Iceberg tables on S3 and registers them in the Glue Data Catalog.

## Metrics Pipeline

The `openaq_metrics_pipeline` DAG:

1. Invokes the billing Lambda, which queries Cost Explorer and writes daily billing records to S3.
2. Starts the three configured Glue crawlers after billing collection completes.
3. Polls each crawler until it returns to `READY`, failing the task when the crawler reports a failed last run.

The configured crawlers cover billing data, Lambda metrics, and Glue metrics. Athena views read the resulting Glue Catalog tables, and QuickSight can query Athena and Redshift for operational, cost, and air-quality dashboards.

## Standalone DAGs

The repository also includes manually triggered DAGs for:

- Invoking the ingestion Lambda.
- Invoking the billing Lambda.
- Running either Glue job independently.
- Running all metrics crawlers independently.
- Running dbt and its tests independently.
- Calling STS `GetCallerIdentity` to verify the AWS identity visible to Airflow.

## Runtime

The Docker Compose stack uses Airflow `2.10.5` with CeleryExecutor, PostgreSQL, and Redis. The custom image installs `dbt-redshift==1.9.0` in `/opt/dbt-venv`.

Airflow reads AWS credentials from the mounted local `~/.aws` directory and dbt configuration from the mounted local `~/.dbt` directory. Resource names and the default OpenAQ country code are defined in `airflow/dags/openaq_config.py`.

