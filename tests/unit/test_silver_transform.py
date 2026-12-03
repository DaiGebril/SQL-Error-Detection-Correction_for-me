"""Silver transformations on an in-memory Bronze DataFrame (no Delta, no MinIO).

Owner: member 4. Needs PySpark and Java: pip install -e ".[bronze]". Skipped otherwise.
"""
import datetime as dt
import os
import sys

import pytest

pytest.importorskip("pyspark")

from sql_agent.pipeline.silver import clean_job as cj  # noqa: E402

BRONZE_DDL = (
    "event_id string, user_id string, session_id string, event_timestamp string, database string, "
    "sql_text string, event_type string, source string, sql_dialect string, schema string, "
    "error_message string, sqlstate string, execution_time_ms double, kafka_topic string, "
    "kafka_partition int, kafka_offset long, kafka_timestamp timestamp, src_ts_ms long, "
    "raw_json string, ingest_ts timestamp, ingest_date date"
)
COLS = [c.split()[0] for c in BRONZE_DDL.split(", ")]
NOW = dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.timezone.utc)


def _row(eid, ts, sql, offset, ingest=NOW, source="kafka", **extra):
    r = dict(
        event_id=eid, user_id="u1", session_id="s1", event_timestamp=ts, database="Demo",
        sql_text=sql, event_type="query_submitted", source=source, sql_dialect="POSTGRES",
        schema=None, error_message=None, sqlstate=None, execution_time_ms=None,
        kafka_topic="valid_events", kafka_partition=0, kafka_offset=offset, kafka_timestamp=ingest,
        src_ts_ms=None, raw_json="{}", ingest_ts=ingest, ingest_date=ingest.date(),
    )
    r.update(extra)
    return tuple(r[c] for c in COLS)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def result(spark):
    rows = [
        _row("evt-00000001", "2026-12-03T09:59:00+00:00",
             "SELECT name FROM customers WHERE city = 'Cairo' AND id = 7", 1),
        # same event delivered twice by Kafka (at-least-once), the copy arrived later
        _row("evt-00000001", "2026-12-03T09:59:00+00:00",
             "SELECT name FROM customers WHERE city = 'Cairo' AND id = 7", 9,
             ingest=NOW + dt.timedelta(minutes=1)),
        _row("evt-00000002", "2026-12-03T09:00:00+00:00", "SELECT 1", 2),          # 60 min late
        _row("evt-00000003", "2020-01-01T00:00:00+00:00", "SELECT 2", 3, source="historical"),
        _row("evt-00000004", "not a time", "SELECT 3", 4),                         # quarantine
        _row("evt-00000005", "2026-12-03T09:59:30+00:00",
             "SELECT * FROM employees WHERE salary > 'high'", 5,
             error_message='invalid input syntax for type numeric: "high"', sqlstate="22P02"),
    ]
    bronze = cj.with_optional_columns(spark.createDataFrame(rows, BRONZE_DDL))
    df = cj.add_reason(cj.prepare_bronze(bronze))
    good = df.filter("reason IS NULL")
    unique = cj.deduplicate(good)
    silver = cj.flag_late(cj.transform(unique, "test-salt"))
    return {
        "silver": {r["event_id"]: r for r in silver.collect()},
        "quarantine": {r["event_id"]: r["reason"] for r in df.filter("reason IS NOT NULL").collect()},
        "kept_offset": unique.filter("event_id = 'evt-00000001'").first()["kafka_offset"],
    }


def test_bad_timestamp_goes_to_quarantine(result):
    assert result["quarantine"] == {"evt-00000004": "bad_timestamp"}


def test_duplicates_keep_the_first_copy_that_arrived(result):
    assert len(result["silver"]) == 4
    assert result["kept_offset"] == 1


def test_late_flag_uses_arrival_delay_and_skips_historical(result):
    s = result["silver"]
    assert s["evt-00000002"]["is_late"] is True
    assert s["evt-00000001"]["is_late"] is False
    assert s["evt-00000003"]["is_late"] is False


def test_error_fields_are_kept_and_values_are_masked(result):
    row = result["silver"]["evt-00000005"]
    assert row["has_error"] is True
    assert row["sqlstate"] == "22P02"
    assert "high" not in row["error_message_masked"]
    assert "high" not in row["sql_masked"]
    assert result["silver"]["evt-00000001"]["has_error"] is False


def test_user_id_is_hashed_and_text_is_normalised(result):
    row = result["silver"]["evt-00000001"]
    assert "user_id" not in row.asDict()
    assert len(row["user_hash"]) == 16
    assert row["database"] == "demo" and row["sql_dialect"] == "postgres"


def test_missing_salt_stops_the_job(monkeypatch):
    monkeypatch.delenv("SILVER_SALT", raising=False)
    with pytest.raises(SystemExit):
        cj.get_salt()
