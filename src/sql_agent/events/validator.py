"""Validator service: sql_queries -> (valid_events | dead_letter_queue).

Owner: member 2

Run:
    python -m sql_agent.events.validator              # runs forever, metrics on :8001
    python -m sql_agent.events.validator --max-idle 10   # stops after 10 s without messages

Every valid event keeps its original bytes and gets a header `src_ts`
(time it entered sql_queries) so we can measure end-to-end latency.
"""
import argparse
import sys
import time

from . import settings
from .consumer import BaseConsumer
from .metrics import Metrics
from .producer import EventProducer
from .validation import validate


class Validator(BaseConsumer):
    def handle(self, msg):
        event, errors = validate(msg.value())
        if errors:
            self.to_dlq(msg, errors, "validation")
            if self.metrics:
                self.metrics.events.labels(result="invalid").inc()
            return
        _, src_ts_ms = msg.timestamp()
        key = str(event["user_id"]).encode("utf-8")
        self.producer.send_raw(settings.TOPIC_VALID, msg.value(), key=key,
                               headers=[("src_ts", str(src_ts_ms).encode())])
        if self.metrics:
            self.metrics.events.labels(result="valid").inc()
            if src_ts_ms > 0:
                self.metrics.latency.observe(time.time() - src_ts_ms / 1000)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Validate sql_queries into valid_events / DLQ")
    parser.add_argument("--max-idle", type=float, default=None, help="stop after N idle seconds")
    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--no-metrics", action="store_true")
    args = parser.parse_args(argv)

    metrics = None if args.no_metrics else Metrics.start(settings.METRICS_PORT)
    validator = Validator([settings.TOPIC_RAW], settings.VALIDATOR_GROUP, EventProducer(),
                          metrics=metrics)
    print(f"validator: {settings.TOPIC_RAW} -> {settings.TOPIC_VALID} | {settings.TOPIC_DLQ}",
          flush=True)
    validator.run(max_idle_s=args.max_idle, max_messages=args.max_messages)
    print(f"validator stopped, processed={validator.processed}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
