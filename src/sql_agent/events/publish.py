"""Publishes the agent's results to Kafka, so the data pipeline sees real analyses.

Off by default. Turn it on with AGENT_PUBLISH_EVENTS=1 (and KAFKA_BOOTSTRAP_SERVERS).
Publishing is best effort: if Kafka is down the user still gets the report, and the
failure is only logged. The events follow schemas/query_event.schema.json.

    analyze()            -> event_type "query_analyzed"
    approve_correction() -> event_type "feedback" (approved = true)
"""
import logging
import os
import uuid
from datetime import datetime, timezone

from . import settings

log = logging.getLogger(__name__)

_producer = None


def enabled():
    return os.getenv("AGENT_PUBLISH_EVENTS", "").strip().lower() in ("1", "true", "yes")


def _get_producer():
    global _producer
    if _producer is None:
        from .producer import EventProducer
        _producer = EventProducer(**{"message.timeout.ms": 5000})
    return _producer


def build_event(report, event_type="query_analyzed", user_id=None, session_id=None,
                database="demo", sql_dialect="postgres"):
    """Turns a FinalReport into a schema-valid event dict."""
    corrections = list(report.corrections or [])
    errors = list(report.errors or [])
    first_error = next((e for e in errors if e.detection_method in (
        "db_execution", "db_error_message", "rule_engine", "codebert")), None)
    event = {
        "event_id": str(uuid.uuid4()),
        "user_id": user_id or "anonymous",
        "session_id": session_id or f"req-{report.request_id}",
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "database": database,
        "sql_text": report.original_sql or "<empty>",
        "event_type": event_type,
        "source": "agent",
        "sql_dialect": sql_dialect,
        "request_id": report.request_id,
        "analysis_status": report.status,
        "error_categories": sorted({e.category for e in errors}),
        "validation_status": report.validation_status,
        "retries_used": report.retries_used,
        "confidence": report.confidence,
        "corrected_sql": corrections[-1].sql if corrections else None,
        "error_message": (
            report.db_error_message
            or (first_error.description if first_error else None)
        ),
    }
    if event_type == "feedback":
        event["approved"] = bool(report.approved)
    return event


def publish(report, event_type="query_analyzed", **context):
    """Sends one event. Returns the event, or None when publishing is off or failed."""
    if not enabled():
        return None
    try:
        event = build_event(report, event_type=event_type, **context)
        producer = _get_producer()
        producer.send_event(settings.TOPIC_RAW, event)
        producer.flush(timeout=2)
        return event
    except Exception as exc:  # never break the user's request because of Kafka
        log.warning("could not publish %s event: %s", event_type, exc)
        return None
