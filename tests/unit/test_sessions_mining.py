"""Sessions, error-to-fix mining and pair quality on small in-memory data.

Owner: member 5. Needs PySpark and Java (pip install -e ".[bronze]"); skipped otherwise.
"""
import datetime as dt
import os
import sys

import pytest

pytest.importorskip("pyspark")

from sql_agent.pipeline.mining import mine_pairs  # noqa: E402
from sql_agent.pipeline.mining_quality import split_pair_quality  # noqa: E402
from sql_agent.pipeline.sessions import build_sessions, sessionize  # noqa: E402

SILVER_DDL = (
    "event_id string, user_hash string, session_id string, event_ts timestamp, database string, "
    "sql_masked string, fingerprint string, has_error boolean, sqlstate string, "
    "error_categories array<string>, error_message_masked string, event_type string, "
    "corrected_sql_masked string, analysis_status string"
)
T0 = dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.timezone.utc)


def ev(eid, user, minutes, sql, error=False, db="shop", fp=None, event_type="query_executed",
       corrected=None, status=None):
    return (eid, user, "client", T0 + dt.timedelta(minutes=minutes), db, sql, fp or f"fp-{sql}",
            error, "42703" if error else None, None, "column does not exist" if error else None,
            event_type, corrected, status)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    s = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "1")
         .getOrCreate())
    yield s
    s.stop()


@pytest.fixture(scope="module")
def mined(spark):
    rows = [
        # user a, session 1: typo, then the fix 2 minutes later
        ev("a1", "a", 0, "SELECT nme FROM customers", error=True),
        ev("a2", "a", 2, "SELECT name FROM customers"),
        # unrelated successful query: not similar, must not be paired
        ev("a3", "a", 3, "SELECT COUNT(*) FROM orders WHERE status = '?'"),
        # 45 minutes later: new session; the error is never fixed
        ev("a4", "a", 48, "SELECT emial FROM customers WHERE id = ?", error=True),
        # user b: fix on another database must not count; fix before error must not count
        ev("b0", "b", 0, "SELECT city FROM customers"),
        ev("b1", "b", 1, "SELECT cty FROM customers", error=True),
        ev("b2", "b", 2, "SELECT city FROM customers", db="other"),
        # user c: same fingerprint (same shape) wins over a closer text
        ev("c1", "c", 0, "SELECT x FROM t WHERE a = ?", error=True, fp="shape1"),
        ev("c2", "c", 1, "SELECT x FROM t WHERE b = ?", fp="other"),
        ev("c3", "c", 2, "SELECT x FROM t WHERE a = ? AND 1 = 1", fp="shape1"),
        # agent: verified correction, no later event
        ev("d1", "d", 0, "SELECT nme FROM employees", error=True,
           event_type="query_analyzed", corrected="SELECT name FROM employees", status="fixed_verified"),
        # approval click is not a query
        ev("d2", "d", 1, "SELECT nme FROM employees", event_type="feedback"),
    ]
    silver = spark.createDataFrame(rows, SILVER_DDL)
    events = sessionize(silver).cache()
    good, bad = split_pair_quality(mine_pairs(events))
    return {
        "events": {r["event_id"]: r for r in events.collect()},
        "sessions": build_sessions(events).collect(),
        "pairs": {r["error_event_id"]: r for r in good.collect()},
        "bad": bad.collect(),
    }


def test_new_session_after_30_minutes_of_inactivity(mined):
    e = mined["events"]
    assert e["a1"]["session_key"] == e["a2"]["session_key"] == e["a3"]["session_key"]
    assert e["a4"]["session_key"] != e["a1"]["session_key"]
    assert e["a2"]["seq_in_session"] == 2


def test_feedback_events_are_not_queries(mined):
    assert "d2" not in mined["events"]


def test_sessions_table_counts_queries_and_errors(mined):
    by_user = {}
    for s in mined["sessions"]:
        by_user.setdefault(s["user_hash"], []).append(s)
    assert len(by_user["a"]) == 2
    first = min(by_user["a"], key=lambda s: s["session_start"])
    assert (first["n_queries"], first["n_errors"], first["duration_s"]) == (3, 1, 180)


def test_error_is_paired_with_the_similar_later_fix(mined):
    p = mined["pairs"]["a1"]
    assert p["fix_event_id"] == "a2"
    assert p["match_method"] == "levenshtein"
    assert p["seconds_to_fix"] == 120


def test_no_pair_without_a_fix_or_on_another_database(mined):
    assert "a4" not in mined["pairs"]
    assert "b1" not in mined["pairs"]


def test_fingerprint_match_wins(mined):
    p = mined["pairs"]["c1"]
    assert (p["fix_event_id"], p["match_method"]) == ("c3", "fingerprint")


def test_agent_correction_becomes_a_pair(mined):
    p = mined["pairs"]["d1"]
    assert p["match_method"] == "agent_correction"
    assert p["fix_sql_masked"] == "SELECT name FROM employees"


def test_quality_rejects_bad_pairs(spark):
    from sql_agent.pipeline.mining import PAIR_COLUMNS

    base = dict(error_event_id="e1", fix_event_id="f1", user_hash="u", session_key="s", database="db",
                error_ts=T0, fix_ts=T0 + dt.timedelta(minutes=1), seconds_to_fix=60, sqlstate="42703",
                error_categories=None, error_message_masked="m", error_sql_masked="SELECT a",
                fix_sql_masked="SELECT b", error_fingerprint="x", fix_fingerprint="y",
                similarity=0.9, match_method="levenshtein")
    cases = [
        dict(base),
        dict(base, error_event_id="e2", fix_ts=T0 - dt.timedelta(minutes=1)),
        dict(base, error_event_id="e3", fix_sql_masked="SELECT a"),
        dict(base, error_event_id="e4", similarity=1.5),
        dict(base, error_event_id="e5", fix_sql_masked=" "),
        dict(base, fix_event_id="f2", fix_ts=T0 + dt.timedelta(minutes=2)),
    ]
    schema = ("error_event_id string, fix_event_id string, user_hash string, session_key string, "
              "database string, error_ts timestamp, fix_ts timestamp, seconds_to_fix long, sqlstate string, "
              "error_categories array<string>, error_message_masked string, error_sql_masked string, "
              "fix_sql_masked string, error_fingerprint string, fix_fingerprint string, similarity double, "
              "match_method string")
    df = spark.createDataFrame([tuple(c[k] for k in PAIR_COLUMNS) for c in cases], schema)
    good, bad = split_pair_quality(df)
    reasons = {(r["error_event_id"], r["fix_event_id"]): r["quarantine_reason"] for r in bad.collect()}
    assert [r["error_event_id"] for r in good.collect()] == ["e1"]
    assert reasons == {
        ("e2", "f1"): "fix_before_error", ("e3", "f1"): "same_sql", ("e4", "f1"): "bad_similarity",
        ("e5", "f1"): "missing_sql", ("e1", "f2"): "duplicate_error",
    }
