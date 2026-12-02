import json
import os
import sys
import time
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, StringType, StructField, StructType
)
from fingerprint import fingerprint
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DELTA_PATH = os.environ.get("SILVER_DELTA_PATH", os.path.join(BASE_DIR, "silver_delta"))
INPUT_PATH = os.path.join(BASE_DIR, "events.jsonl")
OUTPUT_PATH = os.path.join(BASE_DIR, "silver_out.parquet")
QUARANTINE_PATH = os.path.join(BASE_DIR, "quarantine_spark.jsonl")
METRICS_PATH = os.path.join(BASE_DIR, "metrics.json")
LATE_MINUTES = 10
SALT = os.environ.get("SILVER_SALT") or "silver_salt_2026"
REQUIRED_FIELDS = [
    "event_id", "user_id", "session_id",
    "timestamp", "database", "sql_text"
]


def create_spark():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["PYTHONPATH"] = BASE_DIR + os.pathsep + os.environ.get("PYTHONPATH", "")
    builder = (
        SparkSession.builder
        .master("local[*]")
        .appName("silver")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT", "http://localhost:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_USER", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_PASSWORD", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    return configure_spark_with_delta_pip(builder, extra_packages=["org.apache.hadoop:hadoop-aws:3.3.4"]).getOrCreate()


def merge_to_delta(spark, silver_df):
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

def read_bronze(spark):
    bronze = spark.read.format("delta").load("s3a://bronze/events")
    return (
        bronze
        .withColumn("line_id", F.monotonically_increasing_id())
        .select(
            "line_id",
            F.col("raw_json").alias("raw"),
            "event_id", "user_id", "session_id",
            F.col("event_timestamp").alias("timestamp"),
            "database", "sql_text", "event_type", "source", "sql_dialect",
            F.lit(None).cast("string").alias("_corrupt_record"),
        )
        .cache()
    )

def read_events(spark):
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
    return df.select("line_id", "raw", "event.*").cache()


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
    window_spec = Window.partitionBy("event_id").orderBy("line_id")
    return (
        good
        .withColumn("row_number", F.row_number().over(window_spec))
        .filter(F.col("row_number") == 1)
        .drop("row_number")
    )


def transform(unique):
    fingerprint_schema = StructType([
        StructField("fingerprint", StringType()),
        StructField("parsed_ok", BooleanType())
    ])
    fingerprint_udf = F.udf(
        lambda sql: tuple(fingerprint(sql)), fingerprint_schema
    )

    masked = F.regexp_replace("sql_text", r"'(?:[^']|'')*'", "'?'")
    masked = F.regexp_replace(masked, r"\b\d+(\.\d+)?\b", "?")
    return (
        unique
        .withColumn(
            "user_hash",
            F.substring(
                F.sha2(F.concat(F.lit(SALT), F.col("user_id")), 256),
                1, 16
            )
        )
        .withColumn("event_ts", F.try_to_timestamp("timestamp"))
        .withColumn("database", F.lower("database"))
        .withColumn("sql_dialect", F.lower(F.col("sql_dialect")))
        .withColumn("sql_masked", masked)
        .withColumn("fp", fingerprint_udf("sql_text"))
        .select(
            "event_id", "user_hash", "session_id", "event_ts",
            "database", "sql_masked", "line_id","sql_dialect",
            F.col("fp.fingerprint").alias("fingerprint"),
            F.col("fp.parsed_ok").alias("parsed_ok")
        )
        .cache()
    )


def flag_late(silver_df):
    window_spec = (
        Window.orderBy("line_id")
        .rowsBetween(Window.unboundedPreceding, -1)
    )
    return (
        silver_df
        .withColumn("latest_before", F.max("event_ts").over(window_spec))
        .withColumn(
            "is_late",
            (
                F.col("latest_before").cast("long")
                - F.col("event_ts").cast("long")
            ) > LATE_MINUTES * 60
        )
        .fillna({"is_late": False})
        .drop("latest_before")
        .cache()
    )


def save_quarantine(quarantine):
    rows = quarantine.select("line_id", "reason", "raw").collect()
    with open(QUARANTINE_PATH, "w", encoding="utf-8") as file:
        for row in rows:
            file.write(
                json.dumps(row.asDict(), ensure_ascii=False) + "\n"
            )


def save_silver(silver_df):
    start = time.time()
    silver_df.drop("line_id").write.mode("overwrite").parquet(OUTPUT_PATH)
    return time.time() - start


def main():
    spark = create_spark()
    job_start = time.time()

    df = add_reason(read_bronze(spark))
    good = df.filter(F.col("reason").isNull())
    quarantine = df.filter(F.col("reason").isNotNull())

    unique = deduplicate(good)
    silver_df = flag_late(transform(unique))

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
        "bad_percent": round(bad_rows / total_lines * 100, 2),
        "duplicates_removed": duplicates,
        "duplicate_percent": round(duplicates / good_rows * 100, 2),
        "silver_rows": silver_rows,
        "parse_failed": silver_df.filter("parsed_ok = false").count(),
        "distinct_fingerprints":
            silver_df.select("fingerprint").distinct().count(),
        "distinct_users": silver_df.select("user_hash").distinct().count(),
        "late_events": silver_df.filter("is_late = true").count(),
        "delta_rows": spark.read.format("delta").load(DELTA_PATH).count(),
        "write_seconds": round(seconds, 2),
        "job_seconds": round(job_seconds, 2),
        "seconds_per_million_rows": round(job_seconds / (total_lines / 1000000), 2),
    }

    with open(METRICS_PATH, "w", encoding="utf-8") as file:
        json.dump(metrics, file, indent=2)

    print(metrics)
    spark.stop()


if __name__ == "__main__":
    main()