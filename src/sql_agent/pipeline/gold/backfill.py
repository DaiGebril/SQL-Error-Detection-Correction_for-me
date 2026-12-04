"""Backfill for a date range, safe to run twice.

Owner: member 6

Rebuilds the Gold facts of [start, end] from Silver and replaces those days in PostgreSQL:
facts of those days that are no longer in Silver are deleted, the others are upserted, in one
transaction. Running it twice gives the same result. Sessions are computed on all of Silver
(so session keys match the daily job) and then filtered to the range.

    python -m sql_agent.pipeline.gold.backfill --start 2026-12-01 --end 2026-12-03
"""
import argparse
import datetime as dt


def backfill(spark, start, end, silver_path, pairs_path, dsn):
    from pyspark.sql import functions as F

    from sql_agent.pipeline.gold.aggregations import build_fact
    from sql_agent.pipeline.gold.load_postgres import load_fact
    from sql_agent.pipeline.gold.reconciliation import reconcile
    from sql_agent.pipeline.sessions import sessionize

    silver = spark.read.format("delta").load(silver_path)
    pairs = spark.read.format("delta").load(pairs_path)
    events = sessionize(silver)
    feedback = silver.filter(F.col("event_type") == "feedback")
    fact = build_fact(events, pairs, feedback).filter(
        F.col("full_date").between(F.lit(start), F.lit(end))
    ).cache()
    loaded = load_fact(fact, dsn, replace_dates=(start, end))
    return {"loaded": loaded, "reconciliation": reconcile(fact, dsn)}


def main():
    parser = argparse.ArgumentParser(description="Rebuild Gold for a date range")
    parser.add_argument("--start", required=True, type=dt.date.fromisoformat)
    parser.add_argument("--end", required=True, type=dt.date.fromisoformat)
    args = parser.parse_args()
    if args.end < args.start:
        parser.error("--end is before --start")

    from sql_agent.pipeline.gold.aggregations import PAIRS_PATH, PG_DSN, SILVER_PATH
    from sql_agent.pipeline.silver.clean_job import create_spark

    spark = create_spark()
    result = backfill(spark, args.start, args.end, SILVER_PATH, PAIRS_PATH, PG_DSN)
    print(result)
    spark.stop()
    if not result["reconciliation"]["ok"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
