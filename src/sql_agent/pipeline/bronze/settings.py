"""Bronze layer settings, read from environment variables for laptop and Docker runs.

Owner: member 3
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_VALID = os.getenv("TOPIC_VALID", "valid_events")
STARTING_OFFSETS = os.getenv("BRONZE_STARTING_OFFSETS", "earliest")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_PASSWORD", "minioadmin")

BRONZE_TABLE_PATH = os.getenv("BRONZE_TABLE_PATH", "s3a://bronze/events")
BRONZE_CHECKPOINT_PATH = os.getenv("BRONZE_CHECKPOINT_PATH", "s3a://bronze/_checkpoints/valid_events")
QUARANTINE_TABLE_PATH = os.getenv("QUARANTINE_TABLE_PATH", "s3a://quarantine/bronze_events")

HISTORICAL_INPUT_PATH = Path(
    os.getenv("HISTORICAL_INPUT_PATH", ROOT / "data" / "datasets" / "error_dataset_verified.csv")
)

BRONZE_METRICS_PORT = int(os.getenv("BRONZE_METRICS_PORT", "8002"))
TRIGGER_INTERVAL = os.getenv("BRONZE_TRIGGER_INTERVAL", "5 seconds")
# false keeps the stream running when Kafka retention deleted unread messages
# (fine on a laptop). Set BRONZE_FAIL_ON_DATA_LOSS=true to stop instead, so loss is never silent.
FAIL_ON_DATA_LOSS = os.getenv("BRONZE_FAIL_ON_DATA_LOSS", "false").lower()
# Delta idempotent writes: one id per writer, version = micro-batch id.
BRONZE_TXN_APP_ID = os.getenv("BRONZE_TXN_APP_ID", "bronze-valid-events")
VACUUM_RETENTION_HOURS = int(os.getenv("BRONZE_VACUUM_RETENTION_HOURS", "168"))
