"""Kafka settings, read from environment variables so the same code runs on a laptop and in Docker.

Owner: member 2
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_PATH = Path(os.getenv("EVENT_SCHEMA_PATH", ROOT / "schemas" / "query_event.schema.json"))
TOPICS_FILE = Path(os.getenv("KAFKA_TOPICS_FILE", ROOT / "infra" / "kafka" / "topics.yaml"))

TOPIC_RAW = os.getenv("TOPIC_RAW", "sql_queries")
TOPIC_VALID = os.getenv("TOPIC_VALID", "valid_events")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "dead_letter_queue")
TOPIC_FEEDBACK = os.getenv("TOPIC_FEEDBACK", "feedback_events")

VALIDATOR_GROUP = os.getenv("VALIDATOR_GROUP", "event-validator")

RETRY_ATTEMPTS = int(os.getenv("RETRY_ATTEMPTS", "3"))
RETRY_BASE_DELAY_S = float(os.getenv("RETRY_BASE_DELAY_S", "0.2"))
RETRY_MAX_DELAY_S = float(os.getenv("RETRY_MAX_DELAY_S", "5"))

METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))
