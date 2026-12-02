"""Prometheus metrics for Bronze ingestion latency and row counts.

Owner: member 3

- bronze_rows_ingested_total       -> rows written to s3a://bronze/events
- bronze_rows_quarantined_total    -> rows routed to s3a://quarantine/bronze_events
- bronze_ingestion_latency_seconds -> time from Kafka src_ts header to Bronze write
- bronze_batch_duration_seconds    -> micro-batch processing time
"""
from prometheus_client import Counter, Histogram, start_http_server


class BronzeMetrics:
    """Tracks Bronze streaming ingestion metrics exposed on /metrics."""

    def __init__(self):
        self.ingested = Counter("bronze_rows_ingested_total", "Rows written to Bronze Delta table")
        self.quarantined = Counter(
            "bronze_rows_quarantined_total", "Rows routed to Quarantine Delta table", ["reason"]
        )
        self.latency = Histogram(
            "bronze_ingestion_latency_seconds",
            "End-to-end latency from Kafka src_ts header to Bronze write",
            buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0),
        )
        self.batch_duration = Histogram(
            "bronze_batch_duration_seconds",
            "Duration of each Bronze micro-batch",
            buckets=(0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0),
        )

    @classmethod
    def start(cls, port: int) -> "BronzeMetrics":
        """Start the Prometheus HTTP server on the given port and return the metrics instance."""
        metrics = cls()
        start_http_server(port)
        return metrics
