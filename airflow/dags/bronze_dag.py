"""Airflow DAGs for the Bronze jobs.

- bronze_pipeline (daily): streaming health check, then Delta maintenance.
- bronze_historical_load (manual): loads the historical dataset once.
  It used to run every day inside bronze_pipeline and appended the same
  62k rows again each time. It is idempotent now (MERGE on event_id), and
  runs only when triggered.

Owner: member 3
"""
from __future__ import annotations

from datetime import datetime, timedelta
import urllib.request

try:  # Airflow 3
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2
    from airflow import DAG
    from airflow.operators.python import PythonOperator


def _run_historical_load(**_context):
    from sql_agent.pipeline.bronze.historical_loader import load_historical

    return load_historical()


def _check_streaming_health(**_context):
    from sql_agent.pipeline.bronze import settings

    url = f"http://spark-bronze:{settings.BRONZE_METRICS_PORT}/metrics"
    with urllib.request.urlopen(url, timeout=5) as resp:
        if resp.status != 200:
            raise RuntimeError(f"Bronze metrics endpoint returned HTTP {resp.status}")


def _run_maintenance(**_context):
    from sql_agent.pipeline.bronze.maintenance import run_maintenance

    return run_maintenance()


default_args = {
    "owner": "member-3",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="bronze_pipeline",
    default_args=default_args,
    description="Bronze streaming health check and Delta maintenance",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bronze", "delta", "member-3"],
) as dag:
    streaming_health = PythonOperator(
        task_id="streaming_health_check",
        python_callable=_check_streaming_health,
    )

    delta_maintenance = PythonOperator(
        task_id="delta_maintenance",
        python_callable=_run_maintenance,
    )

    streaming_health >> delta_maintenance


with DAG(
    dag_id="bronze_historical_load",
    default_args=default_args,
    description="One-off load of the historical dataset into Bronze (idempotent)",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bronze", "delta", "member-3"],
) as historical_dag:
    PythonOperator(
        task_id="historical_load",
        python_callable=_run_historical_load,
    )
