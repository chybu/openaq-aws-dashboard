# AWS OpenAQ Air Quality Dashboard

I built this project to learn how the pieces of a modern AWS data platform fit together in a real pipeline. It collects recent air-quality data from OpenAQ, processes it incrementally, models it in Redshift, and makes the results available for dashboards in QuickSight.

The main stack is AWS Lambda, S3, Glue, Apache Iceberg, Redshift, dbt, Athena, QuickSight, and Apache Airflow. Airflow runs locally in Docker and orchestrates the AWS workloads.

## Architecture

![AWS OpenAQ air-quality data platform architecture](docs/visual.jpg)

## How It Works

### 1. Collect data from OpenAQ

The pipeline starts in Airflow, which invokes a Lambda function with a country code. It is currently configured for Australia (`AU`).

The Lambda reads the OpenAQ API credentials from Secrets Manager, fetches locations, sensors, and recent measurements, then writes three timestamped JSONL files to S3:

- `location.jsonl`
- `sensor.jsonl`
- `measurement.jsonl`

It also writes run metrics such as status, duration, record counts, and output locations to a separate S3 prefix.

### 2. Build the Iceberg tables

The first Glue job reads the raw JSONL files and writes them into Apache Iceberg tables backed by S3 and registered in the Glue Data Catalog.

The job has two layers of incremental protection. Glue bookmarks can skip S3 objects that were processed by an earlier successful run, while a natural-key anti-join prevents records already present in Iceberg from being appended again.

| Dataset | Natural key |
|---|---|
| Location | `location_id` |
| Sensor | `location_id`, `sensor_id` |
| Measurement | `location_id`, `sensor_id`, `datetime_utc` |

Bookmark tracking only takes effect when **Job bookmarks** is enabled in the AWS Glue job settings. The stable `transformation_ctx` values, `job.init()`, and `job.commit()` in the script allow Glue to maintain that state.

### 3. Clean and load Redshift

The second Glue job reads the Iceberg tables, cleans and casts the source fields, and loads three Redshift staging tables:

```text
staging.stg_location
staging.stg_sensor
staging.stg_measurement
```

This job uses a separate incremental mechanism. It stores a watermark for each table in S3 and only loads rows whose `processing_timestamp` is newer than the saved value. The Glue Redshift connector also uses S3 as temporary storage during the load.

The staging layer intentionally keeps source rows instead of applying business-level deduplication. That work belongs in the dbt layer, where the expected grain is explicit and tested.

### 4. Model the warehouse with dbt

After the staging load finishes, Airflow runs `dbt debug`, `dbt run`, and `dbt test` against Redshift.

The dbt models use incremental merges to build dimensions, measurement facts, daily aggregates, and the final dashboard mart:

| Model | Grain |
|---|---|
| `dim_location` | One row per observed location |
| `dim_parameter` | One row per parameter |
| `dim_sensor` | One row per observed sensor |
| `fact_measurement` | One row per sensor and UTC timestamp |
| `fact_measurement_daily` | One row per date, location, sensor, and parameter |
| `mart_air_quality_daily` | Dashboard-ready data at the same daily grain |

The tests check required IDs, uniqueness, and relationships between dimensions and facts.

### 5. Track operations and cost

The project also collects its own operational data. Lambda and Glue write execution metrics to S3, and a separate Lambda queries AWS Cost Explorer for daily total and per-service costs.

Glue crawlers register these files in the Data Catalog, and Athena views turn the nested records into dashboard-friendly tables:

- `aq_metrics.lambda_metrics_flat`
- `aq_metrics.glue_metrics_flat`
- `aq_metrics.billing_data_daily`

Redshift query activity is available through `analytics.redshift_query_metrics`.

## QuickSight Demo

These images show the dashboards built from the final air-quality mart and the operational metrics datasets:
![Air Quality Dashboard](docs/Air_Quality.jpg)
![Pipeline Metrics Dashboard](docs/Metrics.jpg)

## Airflow

The main DAG, `openaq_air_quality_pipeline`, runs the complete data flow:

```text
ingest_api_data
  -> convert_jsonl_to_parquet
  -> load_parquet_to_redshift
  -> dbt_redshift_transform
```

The two middle task IDs are older names that I kept after moving the storage layer to Iceberg. They now run the JSONL-to-Iceberg job and the Iceberg-to-Redshift job.

A second DAG, `openaq_metrics_pipeline`, collects billing data and refreshes the Glue crawler metadata used by Athena. There are also smaller DAGs for running individual Lambda functions, Glue jobs, crawlers, dbt, and an AWS identity check.

The DAGs currently have no schedule, so I trigger them manually from Airflow while developing and testing the project.

## VPC Connectivity

The clean-to-Redshift Glue job uses a Glue JDBC connection, which places Glue network interfaces inside the configured VPC subnet. From there, the workers need:

- Network and security-group access to Redshift, normally on port `5439`.
- S3 access for Iceberg data, metrics, watermarks, and temporary Redshift files.
- Glue API and Data Catalog access for Iceberg metadata and connection information.
- Secrets Manager or KMS access when the configured resources use them.

For private subnets, these AWS services can be reached through VPC endpoints or a NAT gateway. The Glue execution role controls access to AWS APIs; the Glue connection provides the Redshift database connection details.

## Repository Structure

```text
airflow/                 Local Airflow Docker stack and DAGs
athena/                  Views for billing, Lambda, and Glue metrics
docs/                    More detailed design and implementation notes
glue/                    Glue Spark jobs
lambda_call_api/         OpenAQ ingestion Lambda
lambda_bill/             Cost Explorer billing Lambda
redshift/                Staging DDL, query metrics, and dbt models
```

## What You Need To Run It

The AWS resources are configured outside this repository; infrastructure as code is not included yet. A working deployment needs:

- An OpenAQ secret containing `base_url` and `api_key`.
- S3 locations for raw data, Iceberg tables (S3 Table Bucket), metrics, billing data, watermarks, and Redshift temporary files.
- The two Glue jobs with their required job arguments.
- Glue bookmarks enabled on the JSONL-to-Iceberg job.
- A Glue Data Catalog database and a Glue JDBC connection to Redshift.
- The Redshift staging tables in `redshift/create_staging_tables.sql`.
- Glue crawlers for Lambda metrics, Glue metrics, and billing data.
- IAM permissions and VPC connectivity for the services used by the pipeline.
- A local dbt profile named `air_quality` that connects to Redshift.

AWS resource names and the country code are configured in `airflow/dags/openaq_config.py`. Lambda settings are provided through environment variables, and Glue settings are provided as job arguments.

Credentials, `airflow/.env`, and the local dbt `profiles.yml` should not be committed.

## Run Airflow Locally

The custom image is based on Airflow `2.10.5` and installs `dbt-redshift==1.9.0` in a separate virtual environment.

```bash
cd airflow
docker compose build
docker compose up airflow-init
docker compose up -d
```

Airflow is then available at `http://localhost:8080`. The Docker Compose setup mounts the local AWS and dbt configuration into the Airflow containers.

## More Documentation

- [Airflow orchestration](docs/airflow.md)
- [Staging cleaning rules](docs/staging_cleaning_plan.md)
- [dbt model design](docs/dbt_modeling_plan.md)
- [QuickSight dashboard design](docs/quicksight_plan.md)
