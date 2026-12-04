"""Airflow DAGs for sessions, mining and the ML model.

- sessions_mining (daily, after Silver): sessions table and error-to-fix pairs.
- ml_training (manual): re-trains the TF-IDF classifiers and updates the evaluation report.

Owner: member 5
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
    dag_id="sessions_mining",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["silver", "mining", "member-5"],
) as dag:
    BashOperator(task_id="sessions_and_pairs", bash_command=f"{RUN} sql_agent.pipeline.mining")

with DAG(
    dag_id="ml_training",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["ml", "member-5"],
) as training_dag:
    BashOperator(task_id="train_classifier", bash_command=f"{RUN} sql_agent.ml.train_classifier")
