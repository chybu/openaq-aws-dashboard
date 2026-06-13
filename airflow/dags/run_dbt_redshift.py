from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

from openaq_config import DBT_PROFILES_DIR, DBT_PROJECT_DIR


with DAG(
    dag_id="run_dbt_redshift",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["openaq", "dbt", "redshift"],
) as dag:
    dbt_run_and_test = BashOperator(
        task_id="dbt_run_and_test",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            "dbt debug && "
            "dbt run && "
            "dbt test"
        ),
        env={
            "DBT_PROFILES_DIR": DBT_PROFILES_DIR,
        },
    )
