"""Error to fix mining: pairs a failed query with a similar successful one.

Owner: member 5

For every failed query, look at the successful queries the same user ran LATER in the
same session, on the same database, within MAX_FIX_MINUTES. A candidate matches when:
  1. it has the same fingerprint (same query shape, other values), or
  2. its masked SQL is similar enough: 1 - levenshtein / longer length >= MIN_SIMILARITY.
The best candidate wins: fingerprint matches first, then the highest similarity, then the
earliest one. Corrections proposed by the agent (corrected_sql) are added as pairs too.

Run (Silver must exist, SILVER_SALT is not needed here):
    python -m sql_agent.pipeline.mining
Writes: s3a://silver/sessions, s3a://silver/error_fix_pairs, s3a://quarantine/error_fix_pairs
"""
import json
import os
import time

from sql_agent.pipeline.mining_quality import split_pair_quality
from sql_agent.pipeline.sessions import build_sessions, sessionize

MAX_FIX_MINUTES = int(os.environ.get("MINING_MAX_FIX_MINUTES", "30"))
MIN_SIMILARITY = float(os.environ.get("MINING_MIN_SIMILARITY", "0.6"))

SILVER_PATH = os.environ.get("SILVER_DELTA_PATH", "s3a://silver/events")
SESSIONS_PATH = os.environ.get("SESSIONS_PATH", "s3a://silver/sessions")
PAIRS_PATH = os.environ.get("PAIRS_PATH", "s3a://silver/error_fix_pairs")
PAIRS_QUARANTINE_PATH = os.environ.get("PAIRS_QUARANTINE_PATH", "s3a://quarantine/error_fix_pairs")
METRICS_PATH = os.environ.get(
    "MINING_METRICS_PATH", os.path.join(os.path.dirname(__file__), "mining_metrics.json")
)

PAIR_COLUMNS = [
    "error_event_id", "fix_event_id", "user_hash", "session_key", "database",
    "error_ts", "fix_ts", "seconds_to_fix", "sqlstate", "error_categories",
    "error_message_masked", "error_sql_masked", "fix_sql_masked",
    "error_fingerprint", "fix_fingerprint", "similarity", "match_method",
]


def similarity_col(a, b):
    from pyspark.sql import functions as F

    longest = F.greatest(F.length(a), F.length(b))
    return F.when(longest == 0, F.lit(1.0)).otherwise(
        1 - F.levenshtein(a, b) / longest
    )


def mine_pairs(events_with_sessions, max_minutes=MAX_FIX_MINUTES, min_similarity=MIN_SIMILARITY):
    """Returns one candidate pair per failed query (before quality checks)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    ev = events_with_sessions
    errors = ev.filter(F.col("has_error")).select(
        F.col("event_id").alias("error_event_id"),
        "user_hash", "session_key", "database",
        F.col("event_ts").alias("error_ts"),
        F.col("seq_in_session").alias("error_seq"),
        "sqlstate", "error_categories", "error_message_masked",
        F.col("sql_masked").alias("error_sql_masked"),
        F.col("fingerprint").alias("error_fingerprint"),
        "corrected_sql_masked", "analysis_status",
    )
    fixes = ev.filter(~F.col("has_error")).select(
        F.col("event_id").alias("fix_event_id"),
        F.col("session_key").alias("f_session_key"),
        F.col("database").alias("f_database"),
        F.col("event_ts").alias("fix_ts"),
        F.col("seq_in_session").alias("fix_seq"),
        F.col("sql_masked").alias("fix_sql_masked"),
        F.col("fingerprint").alias("fix_fingerprint"),
    )

    joined = errors.join(
        fixes,
        (errors.session_key == fixes.f_session_key)
        & (errors.database == fixes.f_database)
        & (fixes.fix_seq > errors.error_seq)
        & (fixes.fix_ts.cast("long") - errors.error_ts.cast("long") <= max_minutes * 60),
    )
    scored = (
        joined
        .withColumn("similarity", F.round(similarity_col("error_sql_masked", "fix_sql_masked"), 4))
        .withColumn(
            "match_method",
            F.when(F.col("error_fingerprint") == F.col("fix_fingerprint"), "fingerprint")
            .when(F.col("similarity") >= min_similarity, "levenshtein"),
        )
        .filter(F.col("match_method").isNotNull())
    )
    best = Window.partitionBy("error_event_id").orderBy(
        F.when(F.col("match_method") == "fingerprint", 0).otherwise(1),
        F.col("similarity").desc(),
        F.col("fix_ts").asc(),
        F.col("fix_event_id").asc(),
    )
    user_pairs = (
        scored
        .withColumn("_rank", F.row_number().over(best))
        .filter("_rank = 1")
        .withColumn("seconds_to_fix", F.col("fix_ts").cast("long") - F.col("error_ts").cast("long"))
        .select(*PAIR_COLUMNS)
    )

    # Corrections the agent verified for this query are pairs too (no later event needed).
    agent_pairs = (
        errors
        .filter(F.col("corrected_sql_masked").isNotNull()
                & F.col("analysis_status").isin("fixed_verified", "fixed_unverified"))
        .join(user_pairs.select(F.col("error_event_id").alias("_u")), F.col("error_event_id") == F.col("_u"),
              "left_anti")
        .withColumn("fix_event_id", F.lit(None).cast("string"))
        .withColumn("fix_ts", F.col("error_ts"))
        .withColumn("seconds_to_fix", F.lit(0).cast("long"))
        .withColumn("fix_sql_masked", F.col("corrected_sql_masked"))
        .withColumn("fix_fingerprint", F.lit(None).cast("string"))
        .withColumn("similarity", F.round(similarity_col("error_sql_masked", "corrected_sql_masked"), 4))
        .withColumn("match_method", F.lit("agent_correction"))
        .select(*PAIR_COLUMNS)
    )
    return user_pairs.unionByName(agent_pairs)


def write_delta(df, path, mode="overwrite"):
    # Every run recomputes sessions and pairs from all of Silver, so overwrite is idempotent.
    df.write.format("delta").mode(mode).option("overwriteSchema", "true").save(path)


def main():
    from sql_agent.pipeline.silver.clean_job import create_spark

    spark = create_spark()
    start = time.time()
    silver = spark.read.format("delta").load(SILVER_PATH)
    events = sessionize(silver).cache()
    sessions = build_sessions(events)
    pairs = mine_pairs(events)
    good, bad = split_pair_quality(pairs)

    write_delta(sessions, SESSIONS_PATH)
    write_delta(good, PAIRS_PATH)
    write_delta(bad, PAIRS_QUARANTINE_PATH)

    errors = events.filter("has_error").count()
    n_good = good.count()
    metrics = {
        "query_events": events.count(),
        "sessions": sessions.count(),
        "failed_queries": errors,
        "pairs": n_good,
        "pairs_quarantined": bad.count(),
        "failed_queries_with_fix_percent": round(n_good / max(errors, 1) * 100, 2),
        "by_method": {r["match_method"]: r["count"] for r in good.groupBy("match_method").count().collect()},
        "job_seconds": round(time.time() - start, 2),
    }
    with open(METRICS_PATH, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2)
    print(metrics)
    spark.stop()


if __name__ == "__main__":
    main()
