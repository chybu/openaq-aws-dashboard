from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from openaq_aws import invoke_lambda
from openaq_config import API_LAMBDA_FUNCTION_NAME, OPENAQ_ISO


with DAG(
    dag_id="invoke_api_lambda",
    schedule=None,
    catchup=False,
    tags=["openaq", "lambda", "api"],
) as dag:
    invoke = PythonOperator(
        task_id="invoke_api_lambda",
        python_callable=invoke_lambda,
        op_kwargs={
            "function_name": API_LAMBDA_FUNCTION_NAME,
            "payload": {"iso": OPENAQ_ISO},
        },
    )
