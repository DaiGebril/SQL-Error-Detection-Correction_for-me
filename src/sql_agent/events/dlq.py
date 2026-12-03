"""Dead Letter Queue helper: wraps a bad event with the reason, so nothing is silently dropped.

Owner: member 2

A DLQ record keeps the ORIGINAL payload as text (even if it is broken JSON),
plus where it came from (topic/partition/offset), so it can be inspected and replayed.
"""
import json
from datetime import datetime, timezone


def build_dlq_record(raw, reasons, stage, source_topic=None, partition=None, offset=None, attempts=1):
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", errors="replace")
    return {
        "original_payload": raw,
        "reasons": list(reasons),
        "stage": stage,                      # "validation" or "processing"
        "source_topic": source_topic,
        "source_partition": partition,
        "source_offset": offset,
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
    }


def encode(record):
    return json.dumps(record, ensure_ascii=False).encode("utf-8")


def replay(dlq_records, producer, topic):
    """Send the original payloads back to a topic (after the bug that broke them is fixed).
    Returns how many were replayed."""
    count = 0
    for record in dlq_records:
        producer.send_raw(topic, record["original_payload"].encode("utf-8"))
        count += 1
    producer.flush()
    return count
