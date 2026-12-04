"""Gold aggregations: total queries, error rate, most common errors, trends, correction success rate, feedback quality.

Owner: member 6

build_fact() turns Silver events (with sessions) and the mined error-to-fix pairs into one
fact row per query. The aggregates are SQL views on that fact table in PostgreSQL
(sql/gold/star_schema.sql), so the numbers on the dashboards always match the rows.

Run the Gold job (after Silver and mining):
    python -m sql_agent.pipeline.gold.aggregations
Reads:  s3a://silver/events, s3a://silver/error_fix_pairs
Writes: s3a://gold/fact_query_events (Delta) and the PostgreSQL star schema (GOLD_PG_DSN)
"""
import json
import os
import time

SILVER_PATH = os.environ.get("SILVER_DELTA_PATH", "s3a://silver/events")
PAIRS_PATH = os.environ.get("PAIRS_PATH", "s3a://silver/error_fix_pairs")
GOLD_FACT_PATH = os.environ.get("GOLD_FACT_PATH", "s3a://gold/fact_query_events")
PG_DSN = os.environ.get("GOLD_PG_DSN", "postgresql://sqlagent:sqlagent@localhost:5432/sqlagent")
METRICS_PATH = os.environ.get(
    "GOLD_METRICS_PATH", os.path.join(os.path.dirname(__file__), "gold_metrics.json")
)

FACT_COLUMNS = [
    "event_id", "date_key", "full_date", "user_hash", "category_code", "dialect_code",
    "sql_fingerprint", "has_error", "validation_status", "execution_ms", "retry_count",
    "event_ts", "session_key", "database_name", "event_type", "source", "analysis_status",
    "approved", "fixed_in_session", "fix_method", "seconds_to_fix", "is_late", "sql_masked",
]


def category_code(error_categories, sqlstate, message, has_error):
    """The agent's first category when present, else the category of the real SQLSTATE."""
    if error_categories:
        return sorted(error_categories)[0]
    if not has_error:
        return None
    from sql_agent.ml.features import category_from_sqlstate

    return category_from_sqlstate(sqlstate, message)


def build_fact(events_with_sessions, pairs, feedback=None):
    """One row per query event, with its error category and whether it was fixed."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    to_category = F.udf(category_code, T.StringType())
    fixes = pairs.select(
        F.col("error_event_id").alias("event_id"),
        F.lit(True).alias("fixed_in_session"),
        F.col("match_method").alias("fix_method"),
        F.col("seconds_to_fix").cast("int").alias("seconds_to_fix"),
    ).dropDuplicates(["event_id"])

    fact = events_with_sessions.join(fixes, "event_id", "left")

    if feedback is not None:
        approvals = (
            feedback.filter(F.col("request_id").isNotNull())
            .groupBy("request_id").agg(F.max(F.col("approved").cast("int")).alias("_approved"))
        )
        fact = fact.join(approvals, "request_id", "left").withColumn(
            "approved", F.coalesce(F.col("_approved").cast("boolean"), F.col("approved"))
        )

    return fact.select(
        "event_id",
        F.date_format("event_ts", "yyyyMMdd").cast("int").alias("date_key"),
        F.to_date("event_ts").alias("full_date"),
        "user_hash",
        to_category("error_categories", "sqlstate", "error_message_masked", "has_error").alias("category_code"),
        F.coalesce(F.col("sql_dialect"), F.lit("postgres")).alias("dialect_code"),
        F.col("fingerprint").alias("sql_fingerprint"),
        "has_error",
        "validation_status",
        F.round("execution_time_ms").cast("int").alias("execution_ms"),
        F.coalesce(F.col("retries_used"), F.lit(0)).cast("short").alias("retry_count"),
        "event_ts",
        "session_key",
        F.col("database").alias("database_name"),
        "event_type",
        "source",
        "analysis_status",
        F.col("approved").cast("boolean").alias("approved"),
        F.coalesce(F.col("fixed_in_session"), F.lit(False)).alias("fixed_in_session"),
        "fix_method",
        "seconds_to_fix",
        F.coalesce(F.col("is_late"), F.lit(False)).alias("is_late"),
        "sql_masked",
    )


def daily_totals(fact):
    """Totals per day computed in Spark (used by reconciliation)."""
    from pyspark.sql import functions as F

    return (
        fact.groupBy("full_date")
        .agg(
            F.count("*").alias("total_queries"),
            F.sum(F.col("has_error").cast("int")).alias("failed_queries"),
            F.sum((F.col("has_error") & F.col("fixed_in_session")).cast("int")).alias("fixed_queries"),
        )
    )


def date_range(fact):
    """(first, last) day in the fact DataFrame, or None when it is empty."""
    from pyspark.sql import functions as F

    row = fact.agg(F.min("full_date").alias("a"), F.max("full_date").alias("b")).first()
    return (row["a"], row["b"]) if row and row["a"] else None


def main():
    from pyspark.sql import functions as F

    from sql_agent.pipeline.gold.load_postgres import load_fact
    from sql_agent.pipeline.gold.reconciliation import reconcile
    from sql_agent.pipeline.sessions import sessionize
    from sql_agent.pipeline.silver.clean_job import create_spark

    spark = create_spark()
    start = time.time()
    silver = spark.read.format("delta").load(SILVER_PATH)
    pairs = spark.read.format("delta").load(PAIRS_PATH)
    events = sessionize(silver)
    feedback = silver.filter(F.col("event_type") == "feedback")
    fact = build_fact(events, pairs, feedback).cache()

    fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .partitionBy("full_date").save(GOLD_FACT_PATH)
    # Gold is rebuilt from all of Silver: replace every day it covers, so rows that are no
    # longer in Silver are removed and PostgreSQL mirrors Silver exactly.
    loaded = load_fact(fact, PG_DSN, replace_dates=date_range(fact))
    check = reconcile(fact, PG_DSN)

    metrics = {"fact_rows": fact.count(), "loaded": loaded, "reconciliation": check,
               "job_seconds": round(time.time() - start, 2)}
    with open(METRICS_PATH, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, default=str)
    print(json.dumps(metrics, indent=2, default=str))
    spark.stop()
    if not check["ok"]:
        raise SystemExit("Reconciliation failed: Gold totals differ from Silver")


if __name__ == "__main__":
    main()
