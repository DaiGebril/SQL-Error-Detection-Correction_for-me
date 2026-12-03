"""Spark Structured Streaming: reads Kafka valid_events and writes the Bronze Delta table.

Owner: member 3
"""
from __future__ import annotations

import logging
import time

from sql_agent.pipeline.bronze import settings
from sql_agent.pipeline.bronze.metrics import BronzeMetrics
from sql_agent.pipeline.bronze.quality import split_bronze_quality
from sql_agent.pipeline.bronze.spark_session import build_spark_session

log = logging.getLogger(__name__)


def get_event_struct_schema():
    """Return the Spark StructType matching schemas/query_event.schema.json."""
    from pyspark.sql import types as T

    return T.StructType([
        T.StructField("event_id", T.StringType(), True),
        T.StructField("user_id", T.StringType(), True),
        T.StructField("session_id", T.StringType(), True),
        T.StructField("timestamp", T.StringType(), True),
        T.StructField("database", T.StringType(), True),
        T.StructField("sql_text", T.StringType(), True),
        T.StructField("event_type", T.StringType(), True),
        T.StructField("source", T.StringType(), True),
        T.StructField("sql_dialect", T.StringType(), True),
        T.StructField("schema", T.StringType(), True),
        T.StructField("error_message", T.StringType(), True),
        T.StructField("sqlstate", T.StringType(), True),
        T.StructField("execution_time_ms", T.DoubleType(), True),
        # Analysis result, sent by the agent (events.publish). NULL for simulator events.
        T.StructField("request_id", T.StringType(), True),
        T.StructField("analysis_status", T.StringType(), True),
        T.StructField("error_categories", T.ArrayType(T.StringType()), True),
        T.StructField("validation_status", T.StringType(), True),
        T.StructField("retries_used", T.IntegerType(), True),
        T.StructField("confidence", T.DoubleType(), True),
        T.StructField("corrected_sql", T.StringType(), True),
        T.StructField("approved", T.BooleanType(), True),
    ])


ANALYSIS_FIELDS = (
    "request_id", "analysis_status", "error_categories", "validation_status",
    "retries_used", "confidence", "corrected_sql", "approved",
)


def extract_src_ts_ms(headers_col):
    """Extract the `src_ts` Kafka header (epoch ms) as a long column."""
    from pyspark.sql import functions as F

    src_headers = F.filter(headers_col, lambda h: h["key"] == F.lit("src_ts"))
    return F.when(
        F.size(src_headers) > 0,
        F.element_at(src_headers, 1)["value"].cast("string").cast("long"),
    ).otherwise(F.lit(None).cast("long"))


def parse_kafka_records(raw_df):
    """Parse raw Kafka messages into the Bronze schema, keeping Kafka metadata and headers."""
    from pyspark.sql import functions as F

    event_schema = get_event_struct_schema()
    return (
        raw_df.withColumn("raw_json", F.col("value").cast("string"))
        .withColumn("src_ts_ms", extract_src_ts_ms(F.col("headers")))
        .withColumn("parsed", F.from_json(F.col("raw_json"), event_schema))
        .select(
            F.col("parsed.event_id").alias("event_id"),
            F.col("parsed.user_id").alias("user_id"),
            F.col("parsed.session_id").alias("session_id"),
            F.col("parsed.timestamp").alias("event_timestamp"),
            F.col("parsed.database").alias("database"),
            F.col("parsed.sql_text").alias("sql_text"),
            F.col("parsed.event_type").alias("event_type"),
            F.coalesce(F.col("parsed.source"), F.lit("kafka")).alias("source"),
            F.coalesce(F.col("parsed.sql_dialect"), F.lit("postgres")).alias("sql_dialect"),
            F.col("parsed.schema").alias("schema"),
            F.col("parsed.error_message").alias("error_message"),
            F.col("parsed.sqlstate").alias("sqlstate"),
            F.col("parsed.execution_time_ms").alias("execution_time_ms"),
            *[F.col(f"parsed.{name}").alias(name) for name in ANALYSIS_FIELDS],
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("src_ts_ms"),
            F.col("raw_json"),
            F.current_timestamp().alias("ingest_ts"),
            F.to_date(F.current_timestamp()).alias("ingest_date"),
        )
    )


def write_batch(batch_df, batch_id: int, metrics: BronzeMetrics | None = None) -> None:
    """Process one micro-batch: split quality, write Bronze + Quarantine Delta tables, record metrics."""
    from pyspark.sql import functions as F

    t0 = time.perf_counter()
    if batch_df.isEmpty():
        return

    cached = batch_df.cache()
    try:
        valid_df, quarantine_df = split_bronze_quality(cached)

        valid_count = valid_df.count()
        if valid_count > 0:
            # txnAppId + txnVersion make the write idempotent: if Spark re-runs a
            # micro-batch after a crash, Delta skips it instead of adding duplicates.
            (
                valid_df.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .option("txnAppId", settings.BRONZE_TXN_APP_ID)
                .option("txnVersion", batch_id)
                .partitionBy("ingest_date")
                .save(settings.BRONZE_TABLE_PATH)
            )
            if metrics:
                metrics.ingested.inc(valid_count)
                latencies = (
                    valid_df.filter(F.col("src_ts_ms").isNotNull())
                    .select(((F.unix_millis(F.col("ingest_ts")) - F.col("src_ts_ms")) / 1000.0).alias("lat"))
                    .collect()
                )
                for row in latencies:
                    if row["lat"] is not None and row["lat"] >= 0:
                        metrics.latency.observe(row["lat"])

        q_count = quarantine_df.count()
        if q_count > 0:
            (
                quarantine_df.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .option("txnAppId", settings.BRONZE_TXN_APP_ID + "-quarantine")
                .option("txnVersion", batch_id)
                .partitionBy("ingest_date")
                .save(settings.QUARANTINE_TABLE_PATH)
            )
            if metrics:
                for row in quarantine_df.groupBy("quarantine_reason").count().collect():
                    metrics.quarantined.labels(reason=row["quarantine_reason"]).inc(row["count"])

        elapsed = time.perf_counter() - t0
        if metrics:
            metrics.batch_duration.observe(elapsed)
        log.info("batch=%d valid=%d quarantined=%d elapsed=%.3fs", batch_id, valid_count, q_count, elapsed)
    finally:
        cached.unpersist()


def run_streaming(start_metrics: bool = True) -> None:
    """Start the Spark Structured Streaming job from Kafka valid_events to MinIO Bronze."""
    metrics = BronzeMetrics.start(settings.BRONZE_METRICS_PORT) if start_metrics else None
    spark = build_spark_session("sql-agent-bronze-streaming")
    spark.sparkContext.setLogLevel("WARN")

    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", settings.TOPIC_VALID)
        .option("startingOffsets", settings.STARTING_OFFSETS)
        .option("includeHeaders", "true")
        .option("failOnDataLoss", settings.FAIL_ON_DATA_LOSS)
        .load()
    )

    parsed_df = parse_kafka_records(raw_df)

    query = (
        parsed_df.writeStream.foreachBatch(lambda df, bid: write_batch(df, bid, metrics))
        .option("checkpointLocation", settings.BRONZE_CHECKPOINT_PATH)
        .trigger(processingTime=settings.TRIGGER_INTERVAL)
        .start()
    )
    log.info(
        "Bronze streaming started: topic=%s bootstrap=%s checkpoint=%s target=%s",
        settings.TOPIC_VALID,
        settings.KAFKA_BOOTSTRAP_SERVERS,
        settings.BRONZE_CHECKPOINT_PATH,
        settings.BRONZE_TABLE_PATH,
    )
    query.awaitTermination()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run_streaming()
