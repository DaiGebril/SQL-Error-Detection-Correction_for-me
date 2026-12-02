import json
import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
SILVER_DIR = os.path.join(ROOT, "src", "sql_agent", "pipeline", "silver")
JOB = os.path.join(SILVER_DIR, "clean_job.py")
METRICS = os.path.join(SILVER_DIR, "metrics.json")


def run_job():
    subprocess.run([sys.executable, JOB], check=True, cwd=ROOT)
    with open(METRICS) as f:
        return json.load(f)["delta_rows"]


if __name__ == "__main__":
    first = run_job()
    second = run_job()
    print("delta_rows after run 1:", first)
    print("delta_rows after run 2:", second)
    assert first == second, "Idempotency failed: row count changed"
    print("Idempotency OK")