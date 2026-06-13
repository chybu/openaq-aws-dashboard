from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from openaq_aws import invoke_lambda
from openaq_config import BILLING_LAMBDA_FUNCTION_NAME


with DAG(
    dag_id="invoke_billing_lambda",
    schedule=None,
    catchup=False,
    tags=["openaq", "lambda", "billing"],
) as dag:
    invoke = PythonOperator(
        task_id="invoke_billing_lambda",
        python_callable=invoke_lambda,
        op_kwargs={"function_name": BILLING_LAMBDA_FUNCTION_NAME},
    )
