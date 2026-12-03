"""Kafka producer. Uses user_id as the partition key so one user's events stay in order.

Owner: member 2

Run it to push events from a JSONL file (e.g. the simulator output) into sql_queries:
    python -m sql_agent.events.producer --file data/samples/events.jsonl --rate 200

Lines are sent as-is (even broken ones): the validator decides what is valid, not the producer.
"""
import argparse
import json
import sys
import time

from confluent_kafka import Producer

from . import settings


def producer_config(**overrides):
    config = {
        "bootstrap.servers": settings.BOOTSTRAP_SERVERS,
        "enable.idempotence": True,   # no duplicates from producer retries
        "acks": "all",                # broker confirms only when the write is safe
        "linger.ms": 5,               # wait up to 5 ms to batch messages (throughput)
        "compression.type": "lz4",
    }
    config.update(overrides)
    return config


def key_for(raw):
    """Partition key = user_id. Broken JSON has no user_id, so it gets no key (random partition)."""
    try:
        user_id = json.loads(raw).get("user_id")
    except (ValueError, AttributeError):
        return None
    return str(user_id).encode("utf-8") if user_id else None


class EventProducer:
    def __init__(self, **config_overrides):
        self._producer = Producer(producer_config(**config_overrides))
        self.delivered = 0
        self.failed = 0

    def _on_delivery(self, err, _msg):
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1
            print(f"delivery failed: {err}", file=sys.stderr)

    def send_raw(self, topic, value, key=None, headers=None):
        while True:
            try:
                self._producer.produce(topic, value=value, key=key, headers=headers,
                                       on_delivery=self._on_delivery)
                break
            except BufferError:            # local queue full: let it drain, then try again
                self._producer.poll(0.5)
        self._producer.poll(0)

    def send_event(self, topic, event):
        value = json.dumps(event).encode("utf-8")
        key = str(event["user_id"]).encode("utf-8") if event.get("user_id") else None
        self.send_raw(topic, value, key=key)

    def flush(self, timeout=30):
        return self._producer.flush(timeout)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Send JSONL events to Kafka")
    parser.add_argument("--file", required=True, help="JSONL file, or - for stdin")
    parser.add_argument("--topic", default=settings.TOPIC_RAW)
    parser.add_argument("--rate", type=float, default=0, help="events/second, 0 = as fast as possible")
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args(argv)

    producer = EventProducer()
    stream = sys.stdin if args.file == "-" else open(args.file, encoding="utf-8")
    start, sent = time.monotonic(), 0
    with stream:
        for line in stream:
            line = line.rstrip("\n")
            if not line:
                continue
            producer.send_raw(args.topic, line.encode("utf-8"), key=key_for(line))
            sent += 1
            if args.rate:
                ahead = start + sent / args.rate - time.monotonic()
                if ahead > 0:
                    time.sleep(ahead)
            if args.limit and sent >= args.limit:
                break
    producer.flush()
    elapsed = time.monotonic() - start
    print(f"sent={sent} delivered={producer.delivered} failed={producer.failed} "
          f"seconds={elapsed:.2f} rate={sent / max(elapsed, 1e-9):.0f}/s")
    return 0 if producer.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
