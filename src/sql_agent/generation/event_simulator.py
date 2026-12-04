"""Event Simulator: fake users typing SQL queries, with deliberately broken events.

Examples:
  py event_simulator.py --rate 100 --count 5000 --out events.jsonl
  py event_simulator.py --rate 1000 --count 20000 --out events.jsonl --no-sleep
"""
import argparse
import csv
import heapq
import json
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

MIN_RATE, MAX_RATE = 10, 1000
MAX_SQL_LENGTH = 10000
REQUIRED_FIELDS = ("event_id", "user_id", "session_id", "timestamp", "database", "sql_text")

# JSON Schema of a valid event (member 2 can use it for schema validation).
EVENT_SCHEMA = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "title": "sql_query_event",
    "type": "object",
    "required": list(REQUIRED_FIELDS),
    "properties": {
        "event_id": {"type": "string", "minLength": 1},
        "user_id": {"type": "string", "minLength": 1},
        "session_id": {"type": "string", "minLength": 1},
        "timestamp": {"type": "string", "format": "date-time"},
        "database": {"type": "string", "minLength": 1},
        "sql_text": {"type": "string", "minLength": 1, "maxLength": MAX_SQL_LENGTH},
        "event_type": {"type": "string"},
        "source": {"type": "string"},
    },
}

CORRUPTIONS = ("missing_field", "wrong_type", "bad_timestamp", "empty_sql",
               "null_event_id", "truncated_json", "oversized_sql")


def validate_event(line):
    """Returns (event_or_None, list_of_problems). An empty list means the event is valid."""
    try:
        event = json.loads(line)
    except (ValueError, TypeError):
        return None, ["invalid_json"]
    if not isinstance(event, dict):
        return None, ["not_an_object"]
    problems = []
    for field in REQUIRED_FIELDS:
        if field not in event:
            problems.append(f"missing_{field}")
        elif not isinstance(event[field], str) or not event[field].strip():
            problems.append(f"bad_{field}")
    if "timestamp" not in problems and "timestamp" in event:
        try:
            datetime.fromisoformat(event["timestamp"])
        except ValueError:
            problems.append("bad_timestamp")
    if isinstance(event.get("sql_text"), str) and len(event["sql_text"]) > MAX_SQL_LENGTH:
        problems.append("sql_too_long")
    return event, problems


def iso(moment):
    return moment.isoformat(timespec="milliseconds")


class EventSimulator:
    def __init__(self, queries, rate=100, n_users=200, bad_rate=0.05, dup_rate=0.02,
                 late_rate=0.03, seed=42, start=None):
        if not MIN_RATE <= rate <= MAX_RATE:
            raise ValueError(f"rate must be between {MIN_RATE} and {MAX_RATE} events/second")
        if not queries:
            raise ValueError("no source queries given")
        if bad_rate + dup_rate + late_rate > 1:
            raise ValueError("bad_rate + dup_rate + late_rate must not exceed 1")
        self.queries = queries
        self.rate = rate
        self.users = [f"user_{i:04d}" for i in range(n_users)]
        self.bad_rate, self.dup_rate, self.late_rate = bad_rate, dup_rate, late_rate
        self.rng = random.Random(seed)
        self.clock = start or datetime.now(timezone.utc)
        self.recent = []

    def _new_id(self):
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _make_event(self, user, session, row, sql):
        event = {"event_id": self._new_id(), "user_id": user, "session_id": session,
                 "timestamp": "", "database": row["schema"], "sql_text": sql,
                 "event_type": "query_submitted", "source": "simulator"}
        # The broken query really failed on PostgreSQL: send its error like the platform would,
        # so the pipeline knows which queries failed (sessions, error-to-fix mining, Gold).
        if sql == row.get("bad_sql") and row.get("sqlstate"):
            event["event_type"] = "query_executed"
            event["sqlstate"] = row["sqlstate"]
            event["error_message"] = row.get("error_message") or None
        elif sql == row.get("fixed_sql") and row.get("bad_sql"):
            event["event_type"] = "query_executed"
        return event

    def _start_scenario(self, pending, index, counter):
        rng = self.rng
        row = rng.choice(self.queries)
        user = rng.choice(self.users)
        session = f"sess_{self._new_id()[:8]}"
        scenario = rng.choices(["error_then_fix", "good_only", "error_only"],
                               weights=[50, 30, 20])[0]
        if scenario == "good_only":
            return self._make_event(user, session, row, row["fixed_sql"])
        first = self._make_event(user, session, row, row["bad_sql"])
        if scenario == "error_then_fix":
            follow_up = self._make_event(user, session, row, row["fixed_sql"])
            heapq.heappush(pending, (index + rng.randint(5, 50), next(counter), follow_up))
        return first

    def _corrupt(self, event):
        rng = self.rng
        kind = rng.choice(CORRUPTIONS)
        broken = dict(event)
        if kind == "missing_field":
            del broken[rng.choice(REQUIRED_FIELDS)]
        elif kind == "wrong_type":
            broken["user_id"] = rng.choice([12345, ["a", "b"], None])
        elif kind == "bad_timestamp":
            broken["timestamp"] = rng.choice(["yesterday", "2026-13-45T99:99", "not a date"])
        elif kind == "empty_sql":
            broken["sql_text"] = rng.choice(["", "   "])
        elif kind == "null_event_id":
            broken["event_id"] = None
        elif kind == "oversized_sql":
            broken["sql_text"] = "SELECT 1 " + "-- padding " * 1500
        line = json.dumps(broken)
        if kind == "truncated_json":
            line = line[: len(line) // 2]
        return line, kind

    def stream(self):
        """Infinite generator of (raw_line, kind). kind tells what the event really is."""
        rng = self.rng
        pending, counter, index = [], iter(range(10 ** 9)), 0
        while True:
            if pending and pending[0][0] <= index:
                event = heapq.heappop(pending)[2]
            else:
                event = self._start_scenario(pending, index, counter)
            index += 1
            event["timestamp"] = iso(self.clock)
            self.clock += timedelta(seconds=1.0 / self.rate)

            roll = rng.random()
            if roll < self.bad_rate:
                line, kind = self._corrupt(event)
                yield line, kind
                continue
            kind = "valid"
            if roll < self.bad_rate + self.dup_rate and self.recent:
                event = dict(rng.choice(self.recent))
                kind = "duplicate"
            elif roll < self.bad_rate + self.dup_rate + self.late_rate:
                delay = timedelta(minutes=rng.randint(3, 30))
                event["timestamp"] = iso(self.clock - delay)
                kind = "late"
            if kind != "duplicate":
                self.recent.append(event)
                self.recent = self.recent[-100:]
            yield json.dumps(event), kind


def run(simulator, count, out, realtime=True):
    """Writes `count` events to `out`. Returns a dict with counters and the real rate."""
    kinds = {}
    start = time.monotonic()
    for i, (line, kind) in enumerate(simulator.stream()):
        if i >= count:
            break
        out.write(line + "\n")
        kinds[kind] = kinds.get(kind, 0) + 1
        if realtime:
            ahead = start + (i + 1) / simulator.rate - time.monotonic()
            if ahead > 0.005:
                time.sleep(ahead)
    elapsed = max(time.monotonic() - start, 1e-9)
    return {"kinds": kinds, "seconds": elapsed, "real_rate": count / elapsed}


def load_queries(path):
    with open(path, encoding="utf-8", newline="") as f:
        return [r for r in csv.DictReader(f)
                if r.get("bad_sql") and r.get("fixed_sql") and r.get("schema")]


def main():
    parser = argparse.ArgumentParser(description="SQL query event simulator")
    parser.add_argument("--rate", type=int, default=100, help="events per second (10-1000)")
    parser.add_argument("--count", type=int, default=1000, help="how many events")
    parser.add_argument("--out", default="events.jsonl", help="output file, or - for screen")
    parser.add_argument("--source", default="error_dataset_verified.csv")
    parser.add_argument("--users", type=int, default=200)
    parser.add_argument("--bad-rate", type=float, default=0.05)
    parser.add_argument("--dup-rate", type=float, default=0.02)
    parser.add_argument("--late-rate", type=float, default=0.03)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--no-sleep", action="store_true", help="generate as fast as possible")
    args = parser.parse_args()

    try:
        sim = EventSimulator(load_queries(args.source), rate=args.rate, n_users=args.users,
                             bad_rate=args.bad_rate, dup_rate=args.dup_rate,
                             late_rate=args.late_rate, seed=args.seed)
    except (ValueError, OSError) as e:
        parser.error(str(e))
    out = sys.stdout if args.out == "-" else open(args.out, "w", encoding="utf-8")
    try:
        result = run(sim, args.count, out, realtime=not args.no_sleep)
    finally:
        if out is not sys.stdout:
            out.close()
    print(f"\nWrote {args.count} events in {result['seconds']:.1f}s "
          f"({result['real_rate']:.0f} events/s)", file=sys.stderr)
    for kind, n in sorted(result["kinds"].items()):
        print(f"  {kind}: {n}", file=sys.stderr)


if __name__ == "__main__":
    main()