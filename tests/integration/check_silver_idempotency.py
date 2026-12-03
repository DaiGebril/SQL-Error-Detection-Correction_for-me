import json
import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
SILVER_DIR = os.path.join(ROOT, "src", "sql_agent", "pipeline", "silver")
METRICS = os.path.join(SILVER_DIR, "metrics.json")


def run_job():
    env = {**os.environ, "PYTHONPATH": os.path.join(ROOT, "src")}
    subprocess.run([sys.executable, "-m", "sql_agent.pipeline.silver.clean_job"],
                   check=True, cwd=ROOT, env=env)
    with open(METRICS) as f:
        return json.load(f)["delta_rows"]


if __name__ == "__main__":
    first = run_job()
    second = run_job()
    print("delta_rows after run 1:", first)
    print("delta_rows after run 2:", second)
    assert first == second, "Idempotency failed: row count changed"
    print("Idempotency OK")