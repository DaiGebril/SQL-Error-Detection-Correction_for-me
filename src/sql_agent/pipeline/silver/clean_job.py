"""Silver job: Bronze Delta -> cleaned, deduplicated, privacy-safe Silver Delta.

Owner: member 4. Rules: docs/cleaning_rules.md

Run from the project root (MinIO running, SILVER_SALT set in .env or the environment):
    python -m sql_agent.pipeline.silver.clean_job
"""
import json
import os
import sys
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

try:
    from sql_agent.pipeline.silver.fingerprint import fingerprint
except ImportError:  # run as a plain file: python src/sql_agent/pipeline/silver/clean_job.py
    from fingerprint import fingerprint

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SRC_DIR = os.path.abspath(os.path.join(BASE_DIR, "..", "..", ".."))

BRONZE_PATH = os.environ.get("BRONZE_TABLE_PATH", "s3a://bronze/events")
DELTA_PATH = os.environ.get("SILVER_DELTA_PATH", "s3a://silver/events")
QUARANTINE_PATH = os.environ.get("SILVER_QUARANTINE_PATH", "s3a://quarantine/silver_events")
# Optional extra copy as plain Parquet (for notebooks). Empty = not written.
OUTPUT_PATH = os.environ.get("SILVER_PARQUET_PATH", "")
INPUT_PATH = os.path.join(BASE_DIR, "events.jsonl")
METRICS_PATH = os.environ.get("SILVER_METRICS_PATH", os.path.join(BASE_DIR, "metrics.json"))
LATE_MINUTES = int(os.environ.get("SILVER_LATE_MINUTES", "10"))
REQUIRED_FIELDS = [
    "event_id", "user_id", "session_id",
    "timestamp", "database", "sql_text"
]

# Optional Bronze columns. Older Bronze tables may not have them yet; they are added as NULL.
OPTIONAL_COLUMNS = {
    "event_type": "string", "source": "string", "sql_dialect": "string",
    "error_message": "string", "sqlstate": "string", "execution_time_ms": "double",
    "request_id": "string", "analysis_status": "string",
    "error_categories": "array<string>", "validation_status": "string",
    "retries_used": "int", "confidence": "double", "corrected_sql": "string",
    "approved": "boolean",
    "ingest_ts": "timestamp", "kafka_partition": "int", "kafka_offset": "long",
}
# Analysis result fields sent by the agent (see schemas/query_event.schema.json).
ANALYSIS_COLUMNS = [
    "request_id", "analysis_status", "error_categories", "validation_status",
    "retries_used", "confidence", "corrected_sql", "approved",
]


def get_salt():
    salt = os.environ.get("SILVER_SALT", "").strip()
    if not salt:
        # A default salt in the code would be public, and then the hashes could be reversed.
        raise SystemExit("SILVER_SALT is not set. Put a long random string in .env (see .env.example).")
    return salt


def create_spark():
    from delta import configure_spark_with_delta_pip

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    # Spark workers must import the fingerprint UDF: put src/ and this folder on their path.
    os.environ["PYTHONPATH"] = os.pathsep.join(
        [SRC_DIR, BASE_DIR, os.environ.get("PYTHONPATH", "")]
    )
    builder = (
        SparkSession.builder
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .appName("silver")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT", "http://localhost:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_USER", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_PASSWORD", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    return configure_spark_with_delta_pip(builder, extra_packages=["org.apache.hadoop:hadoop-aws:3.3.4"]).getOrCreate()


def merge_to_delta(spark, silver_df):
    from delta.tables import DeltaTable

    start = time.time()
    new_df = silver_df.drop("line_id")
    if DeltaTable.isDeltaTable(spark, DELTA_PATH):
        (
            DeltaTable.forPath(spark, DELTA_PATH).alias("t")
            .merge(new_df.alias("s"), "t.event_id = s.event_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        new_df.write.format("delta").save(DELTA_PATH)
    return time.time() - start


def with_optional_columns(df):
    for name, dtype in OPTIONAL_COLUMNS.items():
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast(dtype))
    return df


def read_bronze(spark, path=BRONZE_PATH):
    bronze = with_optional_columns(spark.read.format("delta").load(path))
    return prepare_bronze(bronze)


def prepare_bronze(bronze):
    return (
        bronze
        .withColumn("line_id", F.monotonically_increasing_id())
        .select(
            "line_id",
            F.col("raw_json").alias("raw"),
            "event_id", "user_id", "session_id",
            F.col("event_timestamp").alias("timestamp"),
            "database", "sql_text", "event_type", "source", "sql_dialect",
            "error_message", "sqlstate", "execution_time_ms",
            *ANALYSIS_COLUMNS,
            "ingest_ts", "kafka_partition", "kafka_offset",
            F.lit(None).cast("string").alias("_corrupt_record"),
        )
        .cache()
    )


def read_events(spark):
    """Reads the sample JSONL file instead of Bronze (local tests without MinIO)."""
    all_fields = REQUIRED_FIELDS + ["event_type", "source"]
    schema = StructType(
        [StructField(name, StringType()) for name in all_fields]
        + [StructField("_corrupt_record", StringType())]
    )

    raw = (
        spark.read.text(INPUT_PATH)
        .withColumn("line_id", F.monotonically_increasing_id())
    )

    df = raw.select(
        "line_id",
        F.col("value").alias("raw"),
        F.from_json(
            "value",
            schema,
            {"columnNameOfCorruptRecord": "_corrupt_record"}
        ).alias("event")
    )
    return with_optional_columns(df.select("line_id", "raw", "event.*")).cache()


def add_reason(df):
    reason = F.when(F.col("_corrupt_record").isNotNull(), "invalid_json")

    for field in REQUIRED_FIELDS:
        reason = reason.when(F.col(field).isNull(), "missing_" + field)
        reason = reason.when(F.trim(F.col(field)) == "", "bad_" + field)
    reason = reason.when(
        F.try_to_timestamp("timestamp").isNull(), "bad_timestamp"
    )
    reason = reason.when(F.length("sql_text") > 10000, "sql_too_long")

    return df.withColumn("reason", reason)


def deduplicate(good):
    # Keep the copy that reached Bronze first (Kafka order inside a partition).
    window_spec = Window.partitionBy("event_id").orderBy(
        F.col("ingest_ts").asc_nulls_last(),
        F.col("kafka_partition").asc_nulls_last(),
        F.col("kafka_offset").asc_nulls_last(),
        "line_id",
    )
    return (
        good
        .withColumn("row_number", F.row_number().over(window_spec))
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )


def mask_sql_col(col):
    masked = F.regexp_replace(col, r"'(?:[^']|'')*'", "'?'")
    return F.regexp_replace(masked, r"\b\d+(\.\d+)?\b", "?")


def mask_error_col(col):
    # Error messages can quote user values, e.g. invalid input syntax for type integer: "abc".
    masked = F.regexp_replace(col, r"'(?:[^']|'')*'", "'?'")
    return F.regexp_replace(masked, r'(for type \w+(?: \w+)?: )"[^"]*"', '$1"?"')


def transform(unique, salt):
    fingerprint_schema = StructType([
        StructField("fingerprint", StringType()),
        StructField("parsed_ok", BooleanType())
    ])
    fingerprint_udf = F.udf(
        lambda sql: tuple(fingerprint(sql)), fingerprint_schema
    )

    return (
        unique
        .withColumn(
            "user_hash",
            F.substring(
                F.sha2(F.concat(F.lit(salt), F.col("user_id")), 256),
                1, 16
            )
        )
        .withColumn("event_ts", F.try_to_timestamp("timestamp"))
        .withColumn("database", F.lower("database"))
        .withColumn("sql_dialect", F.lower(F.col("sql_dialect")))
        .withColumn("sql_masked", mask_sql_col("sql_text"))
        .withColumn("corrected_sql_masked", mask_sql_col("corrected_sql"))
        .withColumn("error_message_masked", mask_error_col("error_message"))
        .withColumn("has_error", (
            F.col("sqlstate").isNotNull()
            | F.col("error_message").isNotNull()
            | (F.size(F.coalesce("error_categories", F.array().cast("array<string>"))) > 0)
        ))
        .withColumn("fp", fingerprint_udf("sql_text"))
        .select(
            "event_id", "user_hash", "session_id", "event_ts", "ingest_ts",
            "database", "sql_masked", "line_id", "sql_dialect",
            "event_type", "source",
            "has_error", "sqlstate", "error_message_masked", "execution_time_ms",
            "request_id", "analysis_status", "error_categories", "validation_status",
            "retries_used", "confidence", "corrected_sql_masked", "approved",
            F.col("fp.fingerprint").alias("fingerprint"),
            F.col("fp.parsed_ok").alias("parsed_ok")
        )
        .cache()
    )


def flag_late(silver_df):
    # Late = reached Bronze more than LATE_MINUTES after it happened. Computed per row,
    # so it needs no global ordering (a window without partitionBy puts all data on one task).
    # Historical loads replay old data on purpose, so they are never late.
    delay = F.col("ingest_ts").cast("long") - F.col("event_ts").cast("long")
    return (
        silver_df
        .withColumn(
            "is_late",
            F.coalesce(
                (delay > LATE_MINUTES * 60) & (F.coalesce(F.col("source"), F.lit("")) != "historical"),
                F.lit(False),
            ),
        )
        .cache()
    )


def save_quarantine(quarantine):
    # The job re-reads all of Bronze, so the quarantine table is rewritten each run (idempotent).
    (
        quarantine.select("line_id", "event_id", "reason", "raw")
        .withColumn("quarantined_at", F.current_timestamp())
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .save(QUARANTINE_PATH)
    )


def save_silver(silver_df):
    if not OUTPUT_PATH:
        return 0.0
    start = time.time()
    silver_df.drop("line_id").write.mode("overwrite").parquet(OUTPUT_PATH)
    return time.time() - start


def main():
    salt = get_salt()
    spark = create_spark()
    job_start = time.time()

    df = add_reason(read_bronze(spark))
    good = df.filter(F.col("reason").isNull())
    quarantine = df.filter(F.col("reason").isNotNull())

    unique = deduplicate(good)
    silver_df = flag_late(transform(unique, salt))

    save_quarantine(quarantine)
    seconds = save_silver(silver_df)

    merge_seconds = merge_to_delta(spark, silver_df)
    job_seconds = time.time() - job_start

    total_lines = df.count()
    good_rows = good.count()
    bad_rows = quarantine.count()
    silver_rows = silver_df.count()
    duplicates = good_rows - silver_rows

    metrics = {
        "total_lines": total_lines,
        "bad_rows": bad_rows,
        "merge_seconds": round(merge_seconds, 2),
        "bad_percent": round(bad_rows / max(total_lines, 1) * 100, 2),
        "duplicates_removed": duplicates,
        "duplicate_percent": round(duplicates / max(good_rows, 1) * 100, 2),
        "silver_rows": silver_rows,
        "rows_with_error": silver_df.filter("has_error").count(),
        "parse_failed": silver_df.filter("parsed_ok = false").count(),
        "distinct_fingerprints":
            silver_df.select("fingerprint").distinct().count(),
        "distinct_users": silver_df.select("user_hash").distinct().count(),
        "late_events": silver_df.filter("is_late = true").count(),
        "delta_rows": spark.read.format("delta").load(DELTA_PATH).count(),
        "write_seconds": round(seconds, 2),
        "job_seconds": round(job_seconds, 2),
        "seconds_per_million_rows": round(job_seconds / max(total_lines / 1000000, 1e-9), 2),
    }

    with open(METRICS_PATH, "w", encoding="utf-8") as file:
        json.dump(metrics, file, indent=2)

    print(metrics)
    spark.stop()


if __name__ == "__main__":
    main()
