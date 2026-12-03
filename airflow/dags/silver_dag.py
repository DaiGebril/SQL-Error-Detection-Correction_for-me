import os
import sys
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:  # Airflow 2
    from airflow import DAG
    from airflow.operators.bash import BashOperator

ROOT = os.environ.get(
    "PROJECT_ROOT",
    os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")),
)
PY = os.environ.get("SILVER_PYTHON", sys.executable)
SRC = os.path.join(ROOT, "src")

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="silver_dag",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
) as dag:
    run_silver = BashOperator(
        task_id="run_silver",
        bash_command=f"cd {ROOT} && PYTHONPATH={SRC} {PY} -m sql_agent.pipeline.silver.clean_job",
    )