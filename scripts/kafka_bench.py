"""Kafka performance benchmark: throughput, p95 end-to-end latency, consumer lag.

Owner: member 2

Needs the stack running (docker compose up -d). The validator service must be running.
    python scripts/kafka_bench.py --events 50000 --rate 1000
Writes the numbers to docs/reports/kafka_performance.md.
"""
import argparse
import json
import statistics
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

from sql_agent.events import settings
from sql_agent.events.producer import EventProducer

ROOT = Path(__file__).resolve().parents[1]


def validator_lag():
    """Lag of the validator group = end offset - committed offset, summed over partitions."""
    c = Consumer({"bootstrap.servers": settings.BOOTSTRAP_SERVERS, "group.id": settings.VALIDATOR_GROUP,
                  "enable.auto.commit": False})
    parts = c.list_topics(settings.TOPIC_RAW, timeout=10).topics[settings.TOPIC_RAW].partitions
    tps = [TopicPartition(settings.TOPIC_RAW, p) for p in parts]
    lag = 0
    for tp in c.committed(tps, timeout=10):
        _, high = c.get_watermark_offsets(tp, timeout=10)
        lag += high - (tp.offset if tp.offset >= 0 else 0)
    c.close()
    return lag


def percentile(values, p):
    values = sorted(values)
    return values[min(len(values) - 1, int(round(p / 100 * (len(values) - 1))))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=50000)
    ap.add_argument("--rate", type=float, default=1000, help="events/second to produce, 0 = max")
    args = ap.parse_args()

    run = uuid.uuid4().hex[:8]
    latencies, seen = [], set()
    stop = threading.Event()

    def read_valid():
        c = Consumer({"bootstrap.servers": settings.BOOTSTRAP_SERVERS, "group.id": f"bench-{run}",
                      "auto.offset.reset": "latest", "enable.auto.commit": False})
        c.subscribe([settings.TOPIC_VALID])
        while not stop.is_set():
            for msg in c.consume(1000, 0.5):
                if msg.error():
                    continue
                event = json.loads(msg.value())
                if event.get("source") != f"bench-{run}":
                    continue
                seen.add(event["event_id"])
                src_ts = int(dict(msg.headers() or []).get("src_ts", b"0"))
                _, out_ts = msg.timestamp()
                if src_ts > 0:
                    latencies.append((out_ts - src_ts) / 1000)
        c.close()

    reader = threading.Thread(target=read_valid, daemon=True)
    reader.start()
    time.sleep(5)  # let the reader join its group before we produce

    producer = EventProducer()
    lag_samples = []
    start = time.monotonic()
    for i in range(args.events):
        producer.send_event(settings.TOPIC_RAW, {
            "event_id": str(uuid.uuid4()), "user_id": f"user_{i % 200:04d}", "session_id": f"sess_{run}",
            "timestamp": datetime.now(timezone.utc).isoformat(), "database": "bench",
            "sql_text": f"SELECT {i}", "event_type": "query_submitted", "source": f"bench-{run}"})
        if args.rate:
            ahead = start + (i + 1) / args.rate - time.monotonic()
            if ahead > 0:
                time.sleep(ahead)
        if i % max(1, args.events // 10) == 0:
            lag_samples.append(validator_lag())
    producer.flush()
    produce_s = time.monotonic() - start

    deadline = time.monotonic() + 120
    while len(seen) < args.events and time.monotonic() < deadline:
        time.sleep(1)
    total_s = time.monotonic() - start
    stop.set()
    reader.join(5)

    p50 = statistics.median(latencies) if latencies else float("nan")
    p95 = percentile(latencies, 95) if latencies else float("nan")
    p99 = percentile(latencies, 99) if latencies else float("nan")
    rows = [
        ("Events produced", f"{args.events:,}"),
        ("Target produce rate", f"{args.rate:,.0f}/s" if args.rate else "max"),
        ("Actual produce rate", f"{args.events / produce_s:,.0f}/s"),
        ("End-to-end throughput (sql_queries -> valid_events)", f"{len(seen) / total_s:,.0f}/s"),
        ("Events received in valid_events", f"{len(seen):,}"),
        ("Latency p50", f"{p50 * 1000:.0f} ms"),
        ("Latency p95", f"{p95 * 1000:.0f} ms"),
        ("Latency p99", f"{p99 * 1000:.0f} ms"),
        ("Max consumer lag seen", f"{max(lag_samples):,} messages"),
        ("Consumer lag at end", f"{validator_lag():,} messages"),
    ]
    out = ROOT / "docs" / "reports" / "kafka_performance.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    table = "\n".join(f"| {k} | {v} |" for k, v in rows)
    out.write_text(f"""# Kafka performance report

Run on {datetime.now().strftime('%Y-%m-%d %H:%M')} with `python scripts/kafka_bench.py --events {args.events} --rate {args.rate:g}`.

Setup: single Kafka broker (KRaft, Docker), `sql_queries` 6 partitions, one validator instance,
producer with `acks=all` and idempotence on.

| Metric | Value |
|---|---|
{table}

How each number is measured:
- **Throughput**: events found in `valid_events` divided by total run time.
- **Latency**: time the event was written to `sql_queries` (header `src_ts`) to time it was written to `valid_events`.
- **Lag**: end offset of `sql_queries` minus the validator group's committed offset.
""", encoding="utf-8")
    print(table)
    print(f"\nwritten to {out}")


if __name__ == "__main__":
    main()
