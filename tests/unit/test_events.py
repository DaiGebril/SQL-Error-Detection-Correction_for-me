"""Unit tests for member 2's event code. No Kafka needed."""
import json
import unittest
from datetime import datetime, timezone

from sql_agent.events.dlq import build_dlq_record
from sql_agent.events.producer import key_for
from sql_agent.events.retry import (
    PermanentError,
    RetryExhausted,
    TransientError,
    backoff_delay,
    call_with_retry,
)
from sql_agent.events.validation import validate
from sql_agent.generation.event_simulator import EventSimulator

GOOD = {
    "event_id": "386ecbe0-6b65-46a4-8b81-48f6b38a088c",
    "user_id": "user_0129",
    "session_id": "sess_32e70629",
    "timestamp": "2026-11-29T11:21:17.179+00:00",
    "database": "cre_theme_park",
    "sql_text": "SELECT 1",
    "event_type": "query_submitted",
    "source": "simulator",
}


def raw(event):
    return json.dumps(event).encode()


class ValidationTests(unittest.TestCase):
    def test_good_event(self):
        event, errors = validate(raw(GOOD))
        self.assertEqual(errors, [])
        self.assertEqual(event["user_id"], "user_0129")

    def test_broken_json(self):
        self.assertEqual(validate(b'{"event_id": "abc'), (None, ["invalid_json"]))

    def test_not_an_object(self):
        self.assertEqual(validate(b"[1, 2]")[1], ["not_an_object"])

    def test_missing_field(self):
        bad = {k: v for k, v in GOOD.items() if k != "user_id"}
        self.assertTrue(any("user_id" in e for e in validate(raw(bad))[1]))

    def test_wrong_type(self):
        self.assertTrue(validate(raw({**GOOD, "user_id": 12345}))[1])

    def test_blank_sql(self):
        self.assertTrue(validate(raw({**GOOD, "sql_text": "   "}))[1])

    def test_bad_timestamp(self):
        self.assertIn("timestamp: not an ISO 8601 date-time",
                      validate(raw({**GOOD, "timestamp": "yesterday"}))[1])

    def test_timestamp_without_timezone(self):
        self.assertIn("timestamp: missing timezone",
                      validate(raw({**GOOD, "timestamp": "2026-11-29T11:21:17"}))[1])

    def test_unknown_field_rejected(self):
        self.assertTrue(validate(raw({**GOOD, "hacker": 1}))[1])


class SimulatorContractTests(unittest.TestCase):
    """Member 1's simulator and member 2's schema must agree."""

    def test_simulator_events_match_schema(self):
        rows = [{"schema": "s", "bad_sql": f"SELEC {i}", "fixed_sql": f"SELECT {i}"}
                for i in range(30)]
        sim = EventSimulator(rows, rate=100, seed=7, bad_rate=0.2,
                             start=datetime(2026, 1, 1, tzinfo=timezone.utc))
        stream = sim.stream()
        checked = {"good": 0, "bad": 0}
        for _ in range(2000):
            line, kind = next(stream)
            _, errors = validate(line.encode())
            if kind in ("valid", "duplicate", "late"):
                self.assertEqual(errors, [], f"{kind}: {errors}")
                checked["good"] += 1
            else:
                self.assertTrue(errors, f"corruption {kind} was accepted")
                checked["bad"] += 1
        self.assertGreater(checked["bad"], 100)


class DlqTests(unittest.TestCase):
    def test_record_keeps_original_payload(self):
        rec = build_dlq_record(b'{"broken', ["invalid_json"], "validation", "sql_queries", 2, 41)
        self.assertEqual(rec["original_payload"], '{"broken')
        self.assertEqual((rec["source_topic"], rec["source_partition"], rec["source_offset"]),
                         ("sql_queries", 2, 41))
        json.dumps(rec)  # must be serialisable


class RetryTests(unittest.TestCase):
    def test_transient_then_success(self):
        calls = []

        def flaky():
            calls.append(1)
            if len(calls) < 3:
                raise TransientError("db busy")
            return "ok"

        self.assertEqual(call_with_retry(flaky, attempts=3, sleep=lambda s: None), ("ok", 3))

    def test_gives_up(self):
        def always():
            raise TransientError("down")

        with self.assertRaises(RetryExhausted) as ctx:
            call_with_retry(always, attempts=3, sleep=lambda s: None)
        self.assertEqual(ctx.exception.attempts, 3)

    def test_permanent_not_retried(self):
        calls = []

        def bad():
            calls.append(1)
            raise PermanentError("bad event")

        with self.assertRaises(PermanentError):
            call_with_retry(bad, attempts=5, sleep=lambda s: None)
        self.assertEqual(len(calls), 1)

    def test_backoff_grows_and_caps(self):
        self.assertLess(backoff_delay(1, base=1, cap=100), backoff_delay(4, base=1, cap=100))
        self.assertLessEqual(backoff_delay(20, base=1, cap=5), 5 * 1.2)


class KeyTests(unittest.TestCase):
    def test_key_is_user_id(self):
        self.assertEqual(key_for(json.dumps(GOOD)), b"user_0129")

    def test_broken_json_has_no_key(self):
        self.assertIsNone(key_for('{"user_id": "u'))


if __name__ == "__main__":
    unittest.main()
