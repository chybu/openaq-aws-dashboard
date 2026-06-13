from datetime import datetime

import boto3
from airflow import DAG
from airflow.operators.python import PythonOperator


def get_identity():
    sts = boto3.client("sts", region_name="ap-southeast-2")
    identity = sts.get_caller_identity()
    print(identity)


with DAG(
    dag_id="test_aws_identity",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["openaq", "aws"],
) as dag:
    whoami = PythonOperator(
        task_id="aws_sts_get_caller_identity",
        python_callable=get_identity,
    )