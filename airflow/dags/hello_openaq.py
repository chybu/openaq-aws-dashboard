from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="hello_openaq",
    schedule=None,
    catchup=False,
    tags=["openaq"],
) as dag:
    hello = BashOperator(
        task_id="hello",
        bash_command="echo 'Hello OpenAQ Airflow'",
    )