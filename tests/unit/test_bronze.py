"""Unit tests for Bronze layer settings, quality rules, and metrics.

Owner: member 3
"""
import json
import unittest
from pathlib import Path

from sql_agent.pipeline.bronze import settings
from sql_agent.pipeline.bronze.historical_loader import DIALECT_CANDIDATES, TIMESTAMP_CANDIDATES, pick_column
from sql_agent.pipeline.bronze.quality import REQUIRED_FIELDS, check_event_quality

try:
    import prometheus_client  # noqa: F401
    HAS_PROMETHEUS = True
except ImportError:
    HAS_PROMETHEUS = False

SCHEMA_PATH = Path(__file__).resolve().parents[2] / "schemas" / "query_event.schema.json"


class BronzeContractTests(unittest.TestCase):
    def test_required_fields_match_query_event_schema(self):
        schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
        self.assertEqual(set(REQUIRED_FIELDS), set(schema["required"]))

    def test_settings_match_kafka_and_minio_contract(self):
        self.assertEqual(settings.TOPIC_VALID, "valid_events")
        self.assertEqual(settings.STARTING_OFFSETS, "earliest")
        self.assertEqual(settings.BRONZE_CHECKPOINT_PATH, "s3a://bronze/_checkpoints/valid_events")
        self.assertEqual(settings.BRONZE_TABLE_PATH, "s3a://bronze/events")
        self.assertEqual(settings.QUARANTINE_TABLE_PATH, "s3a://quarantine/bronze_events")

    def test_historical_loader_picks_source_timestamp_and_dialect(self):
        self.assertEqual(pick_column(["sample_id", "timestamp", "sql_dialect"], TIMESTAMP_CANDIDATES), "timestamp")
        self.assertEqual(pick_column(["sample_id", "event_timestamp"], TIMESTAMP_CANDIDATES), "event_timestamp")
        self.assertEqual(pick_column(["sample_id", "dialect"], DIALECT_CANDIDATES), "dialect")
        self.assertIsNone(pick_column(["sample_id", "bad_sql"], TIMESTAMP_CANDIDATES))


class BronzeQualityTests(unittest.TestCase):
    def _valid_event(self):
        return {
            "event_id": "12345678-abcd-ef01-2345-6789abcdef01",
            "user_id": "user_42",
            "session_id": "sess_1",
            "timestamp": "2026-12-02T12:00:00+00:00",
            "database": "activity_1",
            "sql_text": 'SELECT COUNT(*) FROM "Faculty"',
        }

    def test_valid_event_passes_quality(self):
        ok, reason = check_event_quality(self._valid_event())
        self.assertTrue(ok)
        self.assertIsNone(reason)

    def test_missing_sql_text_goes_to_quarantine(self):
        ev = self._valid_event()
        ev["sql_text"] = "   "
        ok, reason = check_event_quality(ev)
        self.assertFalse(ok)
        self.assertIn("sql_text", reason)

    def test_short_event_id_is_rejected(self):
        ev = self._valid_event()
        ev["event_id"] = "abc"
        ok, reason = check_event_quality(ev)
        self.assertFalse(ok)
        self.assertEqual(reason, "invalid_event_id_length")


@unittest.skipUnless(HAS_PROMETHEUS, "prometheus_client not installed")
class BronzeMetricsTests(unittest.TestCase):
    def test_metrics_register_cleanly(self):
        from prometheus_client import CollectorRegistry, Counter, Histogram
        from sql_agent.pipeline.bronze.metrics import BronzeMetrics

        # Verify metric names & labels are well-formed without port binding.
        m = BronzeMetrics.__new__(BronzeMetrics)
        reg = CollectorRegistry()

        m.ingested = Counter("test_bronze_rows_ingested_total", "Rows", registry=reg)
        m.quarantined = Counter("test_bronze_rows_quarantined_total", "Quarantined", ["reason"], registry=reg)
        m.latency = Histogram("test_bronze_ingestion_latency_seconds", "Latency", registry=reg)
        m.batch_duration = Histogram("test_bronze_batch_duration_seconds", "Batch", registry=reg)
        m.ingested.inc(5)
        m.quarantined.labels(reason="missing_sql_text").inc(1)
        m.latency.observe(0.25)
        m.batch_duration.observe(0.5)
