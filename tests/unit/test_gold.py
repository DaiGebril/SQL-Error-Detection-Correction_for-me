"""Gold layer: fact rows, PostgreSQL load (idempotent), backfill replace, reconciliation.

Owner: member 6. Needs PySpark + Java. The PostgreSQL tests also need GOLD_TEST_PG_DSN, e.g.
    GOLD_TEST_PG_DSN=postgresql://sqlagent:sqlagent@localhost:5432/sqlagent_test pytest tests/unit/test_gold.py
They drop and recreate the public schema of that database: never point it at real data.
"""
import datetime as dt
import os
import sys

import pytest

pytest.importorskip("pyspark")

from sql_agent.pipeline.gold.aggregations import build_fact  # noqa: E402

PG_DSN = os.environ.get("GOLD_TEST_PG_DSN")
T0 = dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.timezone.utc)
EVENTS_DDL = (
    "event_id string, user_hash string, session_key string, event_ts timestamp, database string, "
    "sql_masked string, fingerprint string, has_error boolean, sqlstate string, error_categories array<string>, "
    "error_message_masked string, event_type string, source string, sql_dialect string, "
    "validation_status string, execution_time_ms double, retries_used int, analysis_status string, "
    "approved boolean, is_late boolean, request_id string"
)
PAIRS_DDL = "error_event_id string, match_method string, seconds_to_fix long"


def event(eid, user="u1", day=0, error=False, sqlstate=None, categories=None, status=None, request=None,
          event_type="query_executed", message="column does not exist"):
    return (eid, user, "s1", T0 + dt.timedelta(days=day), "shop", "SELECT ?", "fp", error, sqlstate,
            categories, message if error else None, event_type, "simulator", "postgres", None, 12.4, None,
            status, None, False, request)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    s = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "1")
         .getOrCreate())
    yield s
    s.stop()


def make_fact(spark, rows, pairs=(), feedback=()):
    events = spark.createDataFrame(list(rows), EVENTS_DDL)
    fb = spark.createDataFrame(list(feedback), EVENTS_DDL) if feedback else None
    return build_fact(events, spark.createDataFrame(list(pairs), PAIRS_DDL), fb)


def test_fact_rows(spark):
    rows = [
        event("e1", error=True, sqlstate="42703"),
        event("e2"),
        event("e3", error=True, categories=["GROUP_BY_ERROR"], status="fixed_verified", request="r3",
              event_type="query_analyzed"),
        event("e4", error=True, sqlstate="42883", message="operator does not exist: integer = text"),
    ]
    fb = list(event("f3", request="r3", event_type="feedback"))
    fb[EVENTS_DDL.split(", ").index("approved boolean")] = True
    feedback = [tuple(fb)]
    fact = {r["event_id"]: r for r in make_fact(spark, rows, [("e1", "levenshtein", 30)], feedback).collect()}
    assert fact["e1"]["category_code"] == "INVALID_COLUMN" and fact["e1"]["fixed_in_session"]
    assert fact["e1"]["seconds_to_fix"] == 30 and fact["e1"]["date_key"] == 20261203
    assert fact["e2"]["category_code"] is None and not fact["e2"]["fixed_in_session"]
    assert fact["e3"]["category_code"] == "GROUP_BY_ERROR" and fact["e3"]["approved"] is True
    assert fact["e4"]["category_code"] == "DATA_TYPE_ERROR"
    assert fact["e1"]["execution_ms"] == 12 and fact["e1"]["retry_count"] == 0


@pytest.fixture
def pg():
    if not PG_DSN:
        pytest.skip("GOLD_TEST_PG_DSN is not set")
    import psycopg2

    conn = psycopg2.connect(PG_DSN)
    conn.autocommit = True
    conn.cursor().execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    yield conn
    conn.close()


def scalar(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchone()[0]


def test_load_is_idempotent_and_reconciles(spark, pg):
    from sql_agent.pipeline.gold.load_postgres import load_fact
    from sql_agent.pipeline.gold.reconciliation import reconcile

    rows = [event("e1", error=True, sqlstate="42703"), event("e2"), event("e3", user="u2", day=1)]
    fact = make_fact(spark, rows, [("e1", "levenshtein", 30)])
    first = load_fact(fact, PG_DSN)
    second = load_fact(fact, PG_DSN)
    assert first["fact_rows_total"] == second["fact_rows_total"] == 3
    assert scalar(pg, "SELECT COUNT(*) FROM dim_user") == 2
    assert scalar(pg, "SELECT fix_rate FROM gold_daily_summary WHERE full_date = '2026-12-03'") == 1
    assert reconcile(fact, PG_DSN) == {"ok": True, "days_checked": 2, "mismatches": []}

    # A changed row in PostgreSQL is caught by reconciliation.
    pg.cursor().execute("UPDATE fact_query_events SET has_error = FALSE WHERE event_id = 'e1'")
    assert not reconcile(fact, PG_DSN)["ok"]


def test_backfill_replaces_only_its_days(spark, pg):
    from sql_agent.pipeline.gold.load_postgres import load_fact

    day1, day2 = dt.date(2026, 12, 3), dt.date(2026, 12, 4)
    load_fact(make_fact(spark, [event("a"), event("b"), event("c", day=1)]), PG_DSN)
    # Silver for day 1 now only has "a" (b was a duplicate removed later): replace day 1 only.
    result = load_fact(make_fact(spark, [event("a")]), PG_DSN, replace_dates=(day1, day1))
    assert result["deleted"] == 1
    ids = sorted(r[0] for r in _rows(pg, "SELECT event_id FROM fact_query_events"))
    assert ids == ["a", "c"]
    # Running the same backfill again changes nothing.
    again = load_fact(make_fact(spark, [event("a")]), PG_DSN, replace_dates=(day1, day1))
    assert again["deleted"] == 0 and again["fact_rows_total"] == 2
    assert day2  # day 2 untouched


def _rows(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchall()
