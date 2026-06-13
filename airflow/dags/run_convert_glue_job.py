from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from openaq_aws import run_glue_job
from openaq_config import CONVERT_GLUE_JOB_NAME


with DAG(
    dag_id="run_convert_glue_job",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["openaq", "glue"],
) as dag:
    run_convert = PythonOperator(
        task_id="run_convert_glue_job",
        python_callable=run_glue_job,
        op_kwargs={"job_name": CONVERT_GLUE_JOB_NAME},
    )
