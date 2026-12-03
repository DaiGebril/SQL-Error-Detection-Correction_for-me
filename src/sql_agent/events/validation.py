"""Schema validation against schemas/query_event.schema.json.

Owner: member 2

validate(raw) takes the raw Kafka bytes and returns (event, errors).
- errors == []  -> the event is valid and goes to valid_events
- errors != []  -> the event goes to dead_letter_queue with these reasons
"""
import json
from datetime import datetime
from functools import lru_cache

from jsonschema import Draft202012Validator

from . import settings


@lru_cache(maxsize=1)
def _validator():
    with open(settings.SCHEMA_PATH, encoding="utf-8") as f:
        schema = json.load(f)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def _check_timestamp(value):
    """JSON Schema does not enforce date-time by default, so we check it ourselves."""
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, AttributeError):
        return "timestamp: not an ISO 8601 date-time"
    if moment.tzinfo is None:
        return "timestamp: missing timezone"
    return None


def validate(raw):
    """Returns (event_or_None, list_of_error_strings)."""
    if isinstance(raw, (bytes, bytearray)):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None, ["invalid_utf8"]
    try:
        event = json.loads(raw)
    except (TypeError, ValueError):
        return None, ["invalid_json"]
    if not isinstance(event, dict):
        return None, ["not_an_object"]

    errors = []
    for err in sorted(_validator().iter_errors(event), key=lambda e: list(e.path)):
        where = ".".join(str(p) for p in err.path) or "event"
        errors.append(f"{where}: {err.message}")

    if isinstance(event.get("timestamp"), str):
        problem = _check_timestamp(event["timestamp"])
        if problem:
            errors.append(problem)
    return event, errors
