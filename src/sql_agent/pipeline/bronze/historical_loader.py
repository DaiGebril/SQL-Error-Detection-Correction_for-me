"""Loads historical dataset into Bronze Delta table in batch using the streaming schema.

Owner: member 3
"""
from __future__ import annotations

import logging
from pathlib import Path

from sql_agent.pipeline.bronze import settings
from sql_agent.pipeline.bronze.quality import split_bronze_quality
from sql_agent.pipeline.bronze.spark_session import build_spark_session

log = logging.getLogger(__name__)


TIMESTAMP_CANDIDATES = ("event_timestamp", "timestamp", "created_at")

# Dataset labels (error_type) -> agent error categories (event schema).
LABEL_TO_CATEGORY = {
    "syntax_error": "SYNTAX_ERROR",
    "invalid_table": "INVALID_TABLE",
    "invalid_column": "INVALID_COLUMN",
    "wrong_join": "JOIN_ERROR",
    "missing_group_by": "GROUP_BY_ERROR",
}
DIALECT_CANDIDATES = ("sql_dialect", "dialect")


def pick_column(columns: list[str] | tuple[str, ...], candidates: tuple[str, ...]) -> str | None:
    """Return the first matching column name from candidates, or None."""
    col_set = set(columns)
    for name in candidates:
        if name in col_set:
            return name
    return None


def load_historical(input_path: Path | str | None = None, target_path: str | None = None) -> dict[str, int]:
    """Read historical CSV/Parquet dataset and append into Bronze with the streaming schema."""
    from pyspark.sql import functions as F

    src = Path(input_path or settings.HISTORICAL_INPUT_PATH)
    dst = target_path or settings.BRONZE_TABLE_PATH

    spark = build_spark_session("sql-agent-bronze-historical")
    spark.sparkContext.setLogLevel("WARN")

    if src.suffix.lower() == ".parquet":
        raw_df = spark.read.parquet(str(src))
    else:
        raw_df = spark.read.option("header", "true").option("escape", '"').csv(str(src))

    now_iso = F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ssXXX")
    ts_col = pick_column(raw_df.columns, TIMESTAMP_CANDIDATES)
    dialect_col = pick_column(raw_df.columns, DIALECT_CANDIDATES)

    event_ts_expr = (
        F.coalesce(F.nullif(F.trim(F.col(ts_col).cast("string")), F.lit("")), now_iso)
        if ts_col
        else now_iso
    )
    dialect_expr = (
        F.coalesce(F.nullif(F.trim(F.col(dialect_col).cast("string")), F.lit("")), F.lit("postgres"))
        if dialect_col
        else F.lit("postgres")
    )

    if "error_type" in raw_df.columns:
        mapping = F.create_map(*[F.lit(x) for kv in LABEL_TO_CATEGORY.items() for x in kv])
        category = mapping[F.col("error_type")]
        categories_expr = F.when(category.isNotNull(), F.array(category)).otherwise(
            F.array().cast("array<string>")
        )
    else:
        categories_expr = F.lit(None).cast("array<string>")
    corrected_expr = (
        F.col("fixed_sql").cast("string") if "fixed_sql" in raw_df.columns
        else F.lit(None).cast("string")
    )

    bronze_df = raw_df.select(
        F.concat(F.lit("hist-"), F.col("sample_id").cast("string")).alias("event_id"),
        F.coalesce(F.col("source_id").cast("string"), F.lit("historical_user")).alias("user_id"),
        F.concat(F.lit("hist-sess-"), F.coalesce(F.col("source_id").cast("string"), F.lit("0"))).alias("session_id"),
        event_ts_expr.alias("event_timestamp"),
        F.col("database").cast("string").alias("database"),
        F.col("bad_sql").cast("string").alias("sql_text"),
        F.lit("query_executed").alias("event_type"),
        F.lit("historical").alias("source"),
        dialect_expr.alias("sql_dialect"),
        F.col("schema").cast("string").alias("schema"),
        F.col("error_message").cast("string").alias("error_message"),
        F.col("sqlstate").cast("string").alias("sqlstate"),
        F.lit(None).cast("double").alias("execution_time_ms"),
        # Same analysis columns as the streaming job, so both can append to one Delta table.
        F.lit(None).cast("string").alias("request_id"),
        F.lit(None).cast("string").alias("analysis_status"),
        categories_expr.alias("error_categories"),
        F.lit(None).cast("string").alias("validation_status"),
        F.lit(None).cast("int").alias("retries_used"),
        F.lit(None).cast("double").alias("confidence"),
        corrected_expr.alias("corrected_sql"),
        F.lit(None).cast("boolean").alias("approved"),
        F.lit("historical").alias("kafka_topic"),
        F.lit(0).cast("int").alias("kafka_partition"),
        F.monotonically_increasing_id().cast("long").alias("kafka_offset"),
        F.current_timestamp().alias("kafka_timestamp"),
        F.lit(None).cast("long").alias("src_ts_ms"),
        F.to_json(F.struct("*")).alias("raw_json"),
        F.current_timestamp().alias("ingest_ts"),
        F.to_date(F.current_timestamp()).alias("ingest_date"),
    )

    valid_df, quarantine_df = split_bronze_quality(bronze_df)
    valid_count = valid_df.count()
    quarantine_count = quarantine_df.count()

    # event_id is deterministic ("hist-<sample_id>"), so a MERGE makes the load
    # idempotent: running it again inserts nothing new.
    inserted = _insert_new(spark, valid_df, dst) if valid_count > 0 else 0
    if quarantine_count > 0:
        _insert_new(spark, quarantine_df, settings.QUARANTINE_TABLE_PATH)

    log.info("Historical load finished: valid=%d inserted=%d quarantined=%d target=%s",
             valid_count, inserted, quarantine_count, dst)
    return {"valid": valid_count, "inserted": inserted, "quarantined": quarantine_count}


def _insert_new(spark, df, path):
    """Append rows whose event_id is not in the Delta table yet. Returns rows inserted."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").mode("append").partitionBy("ingest_date").save(path)
        return df.count()

    table = DeltaTable.forPath(spark, path)
    before = table.toDF().count()
    (
        table.alias("t")
        .merge(df.dropDuplicates(["event_id"]).alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
    return table.toDF().count() - before


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    load_historical()
