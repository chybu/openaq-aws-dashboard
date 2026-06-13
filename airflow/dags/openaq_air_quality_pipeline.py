from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from openaq_aws import invoke_lambda, run_glue_job
from openaq_config import (
    API_LAMBDA_FUNCTION_NAME,
    CLEAN_TO_REDSHIFT_GLUE_JOB_NAME,
    CONVERT_GLUE_JOB_NAME,
    DBT_PROFILES_DIR,
    DBT_PROJECT_DIR,
    OPENAQ_ISO,
)


with DAG(
    dag_id="openaq_air_quality_pipeline",
    schedule=None,
    catchup=False,
    tags=["openaq", "pipeline", "air-quality"],
) as dag:
    ingest_api_data = PythonOperator(
        task_id="ingest_api_data",
        python_callable=invoke_lambda,
        op_kwargs={
            "function_name": API_LAMBDA_FUNCTION_NAME,
            "payload": {"iso": OPENAQ_ISO},
        },
    )

    convert_jsonl_to_parquet = PythonOperator(
        task_id="convert_jsonl_to_parquet",
        python_callable=run_glue_job,
        op_kwargs={"job_name": CONVERT_GLUE_JOB_NAME},
    )

    load_parquet_to_redshift = PythonOperator(
        task_id="load_parquet_to_redshift",
        python_callable=run_glue_job,
        op_kwargs={"job_name": CLEAN_TO_REDSHIFT_GLUE_JOB_NAME},
    )

    dbt_redshift_transform = BashOperator(
        task_id="dbt_redshift_transform",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            "/opt/dbt-venv/bin/dbt debug && "
            "/opt/dbt-venv/bin/dbt run && "
            "/opt/dbt-venv/bin/dbt test"
        ),
        env={
            "DBT_PROFILES_DIR": DBT_PROFILES_DIR,
        },
    )

    (
        ingest_api_data
        >> convert_jsonl_to_parquet
        >> load_parquet_to_redshift
        >> dbt_redshift_transform
    )
