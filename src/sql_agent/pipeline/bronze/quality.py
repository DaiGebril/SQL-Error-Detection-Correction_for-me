"""Data quality on Bronze. Failing rows go to the quarantine bucket.

Owner: member 3
"""
from __future__ import annotations

from typing import Any

REQUIRED_FIELDS = ("event_id", "user_id", "session_id", "timestamp", "database", "sql_text")


def check_event_quality(record: dict[str, Any]) -> tuple[bool, str | None]:
    """Validate required fields on a single Bronze event dict.

    Returns (True, None) when valid, or (False, reason) when invalid.
    """
    missing = [
        field for field in REQUIRED_FIELDS
        if record.get(field) is None or str(record.get(field)).strip() == ""
    ]
    if missing:
        return False, f"missing_or_empty:{','.join(missing)}"
    if len(str(record["event_id"])) < 8:
        return False, "invalid_event_id_length"
    return True, None


def split_bronze_quality(df):
    """Split a Spark DataFrame into (valid_df, quarantine_df) with quarantine_reason."""
    from pyspark.sql import functions as F

    cols = set(df.columns)
    reason_parts = []
    for field in REQUIRED_FIELDS:
        col_name = "event_timestamp" if field == "timestamp" and "timestamp" not in cols else field
        cond = F.col(col_name).isNull() | (F.trim(F.col(col_name).cast("string")) == "")
        reason_parts.append(F.when(cond, F.lit(f"missing_{field}")))

    reason_parts.append(
        F.when(F.length(F.col("event_id")) < 8, F.lit("invalid_event_id_length"))
    )

    reasons_arr = F.array_compact(F.array(*reason_parts))
    annotated = df.withColumn(
        "quarantine_reason",
        F.when(F.size(reasons_arr) > 0, F.concat_ws(",", reasons_arr)).otherwise(F.lit(None)),
    )

    valid_df = annotated.filter(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
    quarantine_df = (
        annotated.filter(F.col("quarantine_reason").isNotNull())
        .withColumn("quarantined_at", F.current_timestamp())
    )
    return valid_df, quarantine_df
