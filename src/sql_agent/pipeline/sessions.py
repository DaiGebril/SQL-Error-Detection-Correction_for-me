"""Sessionization with window functions: groups events into sessions by user and time gap.

Owner: member 5

A new session starts when a user has been inactive for more than SESSION_GAP_MINUTES
(default 30). The session key is a hash of the user and the session start time, so it is
the same on every run over the same data.

Input:  Silver events (s3a://silver/events), see docs/cleaning_rules.md
Output: events with session_key, and one row per session (s3a://silver/sessions)
"""
import os

SESSION_GAP_MINUTES = int(os.environ.get("SESSION_GAP_MINUTES", "30"))

# Events that are not a query (approval clicks) are not part of query sessions.
QUERY_EVENT_TYPES = ("query_submitted", "query_executed", "query_analyzed")


def query_events(silver_df):
    from pyspark.sql import functions as F

    return silver_df.filter(
        F.col("event_type").isNull() | F.col("event_type").isin(*QUERY_EVENT_TYPES)
    ).filter(F.col("event_ts").isNotNull())


def sessionize(silver_df, gap_minutes=SESSION_GAP_MINUTES):
    """Adds session_key, session_start and seq_in_session to every query event."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    events = query_events(silver_df)
    by_user = Window.partitionBy("user_hash").orderBy("event_ts", "event_id")
    gap = F.col("event_ts").cast("long") - F.lag("event_ts").over(by_user).cast("long")
    new_session = F.when(gap.isNull() | (gap > gap_minutes * 60), 1).otherwise(0)

    running = by_user.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    numbered = (
        events
        .withColumn("_new", new_session)
        .withColumn("_session_no", F.sum("_new").over(running))
    )

    in_session = Window.partitionBy("user_hash", "_session_no")
    ordered = in_session.orderBy("event_ts", "event_id")
    return (
        numbered
        .withColumn("session_start", F.min("event_ts").over(in_session))
        .withColumn(
            "session_key",
            F.substring(
                F.sha2(F.concat_ws("|", "user_hash", F.col("session_start").cast("string")), 256),
                1, 16,
            ),
        )
        .withColumn("seq_in_session", F.row_number().over(ordered))
        .drop("_new", "_session_no")
    )


def build_sessions(events_with_sessions):
    """One row per session: start, end, duration, number of queries and errors."""
    from pyspark.sql import functions as F

    return (
        events_with_sessions
        .groupBy("session_key", "user_hash")
        .agg(
            F.min("event_ts").alias("session_start"),
            F.max("event_ts").alias("session_end"),
            F.count("*").alias("n_queries"),
            F.sum(F.col("has_error").cast("int")).alias("n_errors"),
            F.countDistinct("database").alias("n_databases"),
        )
        .withColumn(
            "duration_s",
            F.col("session_end").cast("long") - F.col("session_start").cast("long"),
        )
        .withColumn("error_rate", F.round(F.col("n_errors") / F.col("n_queries"), 4))
    )
