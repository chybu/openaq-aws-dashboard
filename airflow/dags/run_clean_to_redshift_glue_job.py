from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from openaq_aws import run_glue_job
from openaq_config import CLEAN_TO_REDSHIFT_GLUE_JOB_NAME


with DAG(
    dag_id="run_clean_to_redshift_glue_job",
    schedule=None,
    catchup=False,
    tags=["openaq", "glue", "redshift"],
) as dag:
    run_clean_to_redshift = PythonOperator(
        task_id="run_clean_to_redshift_glue_job",
        python_callable=run_glue_job,
        op_kwargs={"job_name": CLEAN_TO_REDSHIFT_GLUE_JOB_NAME},
    )
