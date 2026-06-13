from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from openaq_aws import invoke_lambda, run_crawler
from openaq_config import BILLING_LAMBDA_FUNCTION_NAME, METRICS_CRAWLER_NAMES


with DAG(
    dag_id="openaq_metrics_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    dagrun_timeout=timedelta(minutes=30),
    tags=["openaq", "pipeline", "metrics"],
) as dag:
    collect_billing_metrics = PythonOperator(
        task_id="collect_billing_metrics",
        python_callable=invoke_lambda,
        op_kwargs={"function_name": BILLING_LAMBDA_FUNCTION_NAME},
    )

    crawl_metric_tables = [
        PythonOperator(
            task_id=f"crawl_{crawler_name.replace('-', '_')}",
            python_callable=run_crawler,
            op_kwargs={"crawler_name": crawler_name},
        )
        for crawler_name in METRICS_CRAWLER_NAMES
    ]

    collect_billing_metrics >> crawl_metric_tables
