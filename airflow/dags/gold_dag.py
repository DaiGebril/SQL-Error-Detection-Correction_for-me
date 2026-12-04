"""Airflow DAGs for Gold aggregations, the PostgreSQL load and reconciliation.

- gold_pipeline (daily): build Gold from Silver and the mined pairs, load PostgreSQL,
  reconcile. The task fails when Gold totals differ from Silver.
- gold_backfill (manual): rebuild a date range. Trigger with a config such as
  {"start": "2026-12-01", "end": "2026-12-03"}. Safe to run twice.

Owner: member 6
"""
import os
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
PY = os.environ.get("PIPELINE_PYTHON", "python")
RUN = f"cd {ROOT} && PYTHONPATH={ROOT}/src {PY} -m"

default_args = {"retries": 2, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="gold_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["gold", "member-6"],
) as dag:
    BashOperator(task_id="build_load_reconcile", bash_command=f"{RUN} sql_agent.pipeline.gold.aggregations")

with DAG(
    dag_id="gold_backfill",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["gold", "member-6"],
) as backfill_dag:
    BashOperator(
        task_id="backfill",
        bash_command=(
            f"{RUN} sql_agent.pipeline.gold.backfill "
            "--start {{ dag_run.conf['start'] }} --end {{ dag_run.conf['end'] }}"
        ),
    )
