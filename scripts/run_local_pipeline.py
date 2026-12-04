"""Runs the data pipeline in memory on a laptop: no Kafka, MinIO or Delta needed.

simulator events (JSONL) -> Bronze parsing + quality -> Silver -> sessions -> error-to-fix
pairs -> Gold fact rows (-> PostgreSQL when --pg-dsn is given).

It uses the same functions as the real jobs, so it is a quick way to demo the pipeline
and to check each layer. Run from the project root:

    python scripts/run_local_pipeline.py --events 20000
    python scripts/run_local_pipeline.py --events 20000 --pg-dsn postgresql://sqlagent:sqlagent@localhost:5432/sqlagent

Needs: pip install -e ".[bronze,gold]" and Java 17+.
"""
import argparse
import csv
import datetime as dt
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from sql_agent.generation.event_simulator import EventSimulator  # noqa: E402

DATASET = ROOT / "data" / "datasets" / "error_dataset_verified.csv"


def simulate(n_events, seed=42, start=None, rate=100):
    """Simulator events plus the 'kind' the simulator says each one is.

    By default the stream ends now, so only the simulator's late events count as late.
    """
    with open(DATASET, encoding="utf-8", newline="") as f:
        rows = [r for r in csv.DictReader(f) if r.get("bad_sql") and r.get("fixed_sql")]
    start = start or dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=n_events / rate)
    sim = EventSimulator(rows, rate=rate, seed=seed, start=start)
    stream = sim.stream()
    return [next(stream) for _ in range(n_events)]


def agent_events(n, seed=42, approve_rate=0.7):
    """Runs the real agent (LLM off) on labelled queries and returns its Kafka events:
    one query_analyzed event per analysis, and a feedback event when the user approves."""
    import random

    from sql_agent import agent
    from sql_agent.evaluation.synthetic import build_dataset
    from sql_agent.events.publish import build_event

    agent.LLM_FN = lambda *a, **k: None
    agent.AUDIT_LOG = str(ROOT / "data" / "logs" / "local_pipeline_audit.jsonl")
    rng = random.Random(seed)
    queries = [r["sql"] for r in build_dataset()]
    events = []
    for i in range(n):
        user = f"agent_user_{rng.randrange(20):02d}"
        report = agent.analyze(rng.choice(queries))
        events.append(json.dumps(build_event(report, user_id=user, session_id=f"ui-{user}")))
        if report.approval_required and rng.random() < approve_rate:
            approved = report.model_copy(update={"approved": True})
            events.append(json.dumps(build_event(approved, "feedback", user_id=user, session_id=f"ui-{user}")))
    return events


def spark_session():
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ["PYTHONPATH"] = os.pathsep.join([str(ROOT / "src"), os.environ.get("PYTHONPATH", "")])
    return (
        SparkSession.builder.master("local[*]")
        .appName("local-pipeline")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "3g")
        .getOrCreate()
    )


def to_bronze(spark, lines):
    """Kafka-like rows -> the Bronze table, with the real parsing and quality split."""
    from pyspark.sql import types as T

    from sql_agent.events.validation import validate
    from sql_agent.pipeline.bronze.quality import split_bronze_quality
    from sql_agent.pipeline.bronze.streaming_job import parse_kafka_records

    now = dt.datetime.now(dt.timezone.utc)
    kafka_schema = T.StructType([
        T.StructField("value", T.BinaryType()),
        T.StructField("headers", T.ArrayType(T.StructType([
            T.StructField("key", T.StringType()), T.StructField("value", T.BinaryType())]))),
        T.StructField("topic", T.StringType()),
        T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()),
        T.StructField("timestamp", T.TimestampType()),
    ])
    rows, dlq = [], 0
    for i, line in enumerate(lines):
        # The Kafka validator sends events that break the schema to the DLQ.
        if validate(line.encode())[1]:
            dlq += 1
            continue
        rows.append((line.encode(), [], "valid_events", 0, i, now))
    valid, quarantine = split_bronze_quality(parse_kafka_records(spark.createDataFrame(rows, kafka_schema)))
    return valid, quarantine, dlq


def to_silver(bronze, salt="local-demo-salt"):
    from pyspark.sql import functions as F

    from sql_agent.pipeline.silver import clean_job as cj

    df = cj.add_reason(cj.prepare_bronze(cj.with_optional_columns(bronze)))
    good = df.filter(F.col("reason").isNull())
    return cj.flag_late(cj.transform(cj.deduplicate(good), salt)).drop("line_id")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--events", type=int, default=20000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--agent-events", type=int, default=300,
                        help="how many analyses to run through the real agent and add as events")
    parser.add_argument("--pg-dsn", default=None, help="load Gold into this PostgreSQL database")
    parser.add_argument("--out", default=str(ROOT / "data" / "local_pipeline_metrics.json"))
    args = parser.parse_args()

    from pyspark.sql import functions as F

    from sql_agent.pipeline.mining import mine_pairs
    from sql_agent.pipeline.mining_quality import split_pair_quality
    from sql_agent.pipeline.sessions import build_sessions, sessionize

    timings = {}
    t = time.time()
    lines = [line for line, _ in simulate(args.events, args.seed)]
    lines += agent_events(args.agent_events, args.seed)
    timings["simulate_s"] = round(time.time() - t, 2)

    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    t = time.time()
    bronze, bronze_q, dlq = to_bronze(spark, lines)
    bronze = bronze.cache()
    silver = to_silver(bronze).cache()
    n_silver = silver.count()
    timings["bronze_silver_s"] = round(time.time() - t, 2)

    t = time.time()
    events = sessionize(silver).cache()
    sessions = build_sessions(events)
    good, bad = split_pair_quality(mine_pairs(events))
    good = good.cache()
    n_pairs = good.count()
    timings["sessions_mining_s"] = round(time.time() - t, 2)

    metrics = {
        "events": len(lines), "dlq": dlq, "bronze_quarantine": bronze_q.count(),
        "silver_rows": n_silver, "sessions": sessions.count(),
        "failed_queries": events.filter("has_error").count(),
        "pairs": n_pairs, "pairs_quarantined": bad.count(),
    }

    if args.pg_dsn:
        from sql_agent.pipeline.gold.aggregations import build_fact, date_range
        from sql_agent.pipeline.gold.load_postgres import load_fact
        from sql_agent.pipeline.gold.reconciliation import reconcile

        t = time.time()
        fact = build_fact(events, good, silver.filter(F.col("event_type") == "feedback")).cache()
        metrics["gold_rows"] = fact.count()
        metrics["loaded"] = load_fact(fact, args.pg_dsn, replace_dates=date_range(fact))
        timings["gold_load_s"] = round(time.time() - t, 2)
        metrics["reconciliation"] = reconcile(fact, args.pg_dsn)

    metrics["timings"] = timings
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(metrics, indent=2, default=str), encoding="utf-8")
    print(json.dumps(metrics, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
