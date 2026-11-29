import io
import itertools
import json
import unittest
from datetime import datetime, timedelta, timezone

from sql_agent.generation.event_simulator import (CORRUPTIONS, EventSimulator, MAX_RATE, MIN_RATE, run,
                             validate_event)

ROWS = [{"schema": "s", "bad_sql": f"SELEC {i}", "fixed_sql": f"SELECT {i}"}
        for i in range(30)]
START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def take(sim, n):
    return list(itertools.islice(sim.stream(), n))


class ValidationTests(unittest.TestCase):
    def test_good_event_is_valid(self):
        sim = EventSimulator(ROWS, bad_rate=0, dup_rate=0, late_rate=0, start=START)
        line, kind = take(sim, 1)[0]
        event, problems = validate_event(line)
        self.assertEqual(kind, "valid")
        self.assertEqual(problems, [])
        self.assertEqual(event["source"], "simulator")

    def test_every_broken_kind_is_caught_by_the_validator(self):
        sim = EventSimulator(ROWS, bad_rate=1.0, dup_rate=0, late_rate=0, seed=3, start=START)
        seen = set()
        for line, kind in take(sim, 400):
            _, problems = validate_event(line)
            self.assertTrue(problems, f"{kind} was not caught: {line[:80]}")
            seen.add(kind)
        self.assertEqual(seen, set(CORRUPTIONS))

    def test_validator_rejects_garbage(self):
        self.assertEqual(validate_event("not json")[1], ["invalid_json"])
        self.assertEqual(validate_event("[1, 2]")[1], ["not_an_object"])
        self.assertIn("missing_user_id", validate_event('{"event_id": "a"}')[1])


class StreamTests(unittest.TestCase):
    def test_valid_duplicate_and_late_events_pass_validation(self):
        sim = EventSimulator(ROWS, seed=1, start=START)
        for line, kind in take(sim, 3000):
            _, problems = validate_event(line)
            if kind in ("valid", "duplicate", "late"):
                self.assertEqual(problems, [], f"{kind}: {line[:80]}")
            else:
                self.assertTrue(problems, f"{kind}: {line[:80]}")

    def test_broken_rate_is_close_to_the_requested_rate(self):
        sim = EventSimulator(ROWS, bad_rate=0.05, seed=5, start=START)
        events = take(sim, 20000)
        broken = sum(1 for _, k in events if k in CORRUPTIONS)
        self.assertAlmostEqual(broken / len(events), 0.05, delta=0.01)

    def test_duplicates_repeat_an_earlier_event_id(self):
        sim = EventSimulator(ROWS, dup_rate=0.2, bad_rate=0, late_rate=0, seed=2, start=START)
        ids = set()
        duplicates = 0
        for line, kind in take(sim, 2000):
            event_id = json.loads(line)["event_id"]
            if kind == "duplicate":
                duplicates += 1
                self.assertIn(event_id, ids)
            ids.add(event_id)
        self.assertGreater(duplicates, 0)

    def test_late_events_have_an_older_timestamp(self):
        sim = EventSimulator(ROWS, late_rate=0.3, bad_rate=0, dup_rate=0, seed=4, start=START)
        late = [json.loads(line) for line, kind in take(sim, 1000) if kind == "late"]
        self.assertTrue(late)
        for event in late:
            self.assertLess(datetime.fromisoformat(event["timestamp"]), START + timedelta(seconds=10))

    def test_error_sessions_send_the_bad_query_before_the_fix(self):
        sim = EventSimulator(ROWS, bad_rate=0, dup_rate=0, late_rate=0, seed=6, start=START)
        sessions = {}
        for line, _ in take(sim, 2000):
            event = json.loads(line)
            sessions.setdefault(event["session_id"], []).append(event["sql_text"])
        pairs = [s for s in sessions.values() if len(s) == 2]
        self.assertTrue(pairs)
        for first, second in pairs:
            self.assertTrue(first.startswith("SELEC "))
            self.assertTrue(second.startswith("SELECT "))

    def test_same_seed_gives_the_same_stream(self):
        a = take(EventSimulator(ROWS, seed=9, start=START), 200)
        b = take(EventSimulator(ROWS, seed=9, start=START), 200)
        self.assertEqual(a, b)

    def test_timestamps_follow_the_requested_rate(self):
        sim = EventSimulator(ROWS, rate=100, bad_rate=0, dup_rate=0, late_rate=0, start=START)
        stamps = [datetime.fromisoformat(json.loads(l)["timestamp"]) for l, _ in take(sim, 101)]
        self.assertAlmostEqual((stamps[-1] - stamps[0]).total_seconds(), 1.0, delta=0.05)


class RateAndRunTests(unittest.TestCase):
    def test_rate_must_be_between_10_and_1000(self):
        for rate in (MIN_RATE - 1, MAX_RATE + 1):
            with self.assertRaises(ValueError):
                EventSimulator(ROWS, rate=rate)
        EventSimulator(ROWS, rate=MIN_RATE)
        EventSimulator(ROWS, rate=MAX_RATE)

    def test_probabilities_must_not_exceed_one(self):
        with self.assertRaises(ValueError):
            EventSimulator(ROWS, bad_rate=0.6, dup_rate=0.3, late_rate=0.3)

    def test_run_writes_the_requested_number_of_lines(self):
        out = io.StringIO()
        result = run(EventSimulator(ROWS, seed=1), 500, out, realtime=False)
        self.assertEqual(len(out.getvalue().splitlines()), 500)
        self.assertEqual(sum(result["kinds"].values()), 500)

    def test_run_keeps_the_requested_pace(self):
        out = io.StringIO()
        result = run(EventSimulator(ROWS, rate=200, seed=1), 100, out, realtime=True)
        self.assertGreaterEqual(result["seconds"], 0.45)
        self.assertLess(result["seconds"], 2.0)


if __name__ == "__main__":
    unittest.main()