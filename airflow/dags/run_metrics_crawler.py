from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from openaq_aws import run_crawler
from openaq_config import METRICS_CRAWLER_NAMES


with DAG(
    dag_id="run_metrics_crawler",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["openaq", "glue", "crawler", "metrics"],
) as dag:
    for crawler_name in METRICS_CRAWLER_NAMES:
        PythonOperator(
            task_id=f"run_{crawler_name.replace('-', '_')}",
            python_callable=run_crawler,
            op_kwargs={"crawler_name": crawler_name},
        )
