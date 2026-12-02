"""Kill the validator in the middle of a run, restart it, and check that no message is lost.

Owner: member 2

Needs a running Kafka (docker compose up -d kafka kafka-init). Skipped otherwise.
    pytest -q tests/integration/test_no_message_loss.py -s

Uses its own temporary topics and consumer group, so it never touches real data.
"""
import json
import os
import signal
import subprocess
import sys
import time
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic

from sql_agent.events.producer import EventProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ROOT = Path(__file__).resolve().parents[2]
N_EVENTS = int(os.getenv("NOLOSS_EVENTS", "20000"))


def kafka_up():
    try:
        AdminClient({"bootstrap.servers": BOOTSTRAP}).list_topics(timeout=3)
        return True
    except Exception:
        return False


@unittest.skipUnless(kafka_up(), f"Kafka not reachable at {BOOTSTRAP}")
class NoMessageLossTest(unittest.TestCase):
    def setUp(self):
        run = uuid.uuid4().hex[:8]
        self.topics = {"raw": f"test_raw_{run}", "valid": f"test_valid_{run}", "dlq": f"test_dlq_{run}"}
        self.group = f"test-validator-{run}"
        self.admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
        futures = self.admin.create_topics(
            [NewTopic(t, num_partitions=6, replication_factor=1) for t in self.topics.values()])
        for f in futures.values():
            f.result()

    def tearDown(self):
        for f in self.admin.delete_topics(list(self.topics.values())).values():
            try:
                f.result()
            except Exception:
                pass

    def _start_validator(self, *extra):
        env = {**os.environ, "PYTHONPATH": str(ROOT / "src"), "KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP,
               "TOPIC_RAW": self.topics["raw"], "TOPIC_VALID": self.topics["valid"],
               "TOPIC_DLQ": self.topics["dlq"], "VALIDATOR_GROUP": self.group}
        return subprocess.Popen([sys.executable, "-m", "sql_agent.events.validator", "--no-metrics", *extra],
                                env=env, cwd=ROOT)

    def _count(self, topic, expect, timeout=60):
        consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"counter-{uuid.uuid4().hex}",
                             "auto.offset.reset": "earliest", "enable.auto.commit": False})
        consumer.subscribe([topic])
        ids, total, deadline = set(), 0, time.monotonic() + timeout
        while time.monotonic() < deadline and len(ids) < expect:
            for msg in consumer.consume(1000, 1.0):
                if msg.error():
                    continue
                total += 1
                ids.add(json.loads(msg.value())["event_id"])
        consumer.close()
        return ids, total

    def test_kill_and_restart(self):
        # 1) produce N valid events
        producer = EventProducer()
        now = datetime.now(timezone.utc).isoformat()
        sent_ids = set()
        for i in range(N_EVENTS):
            event = {"event_id": str(uuid.uuid4()), "user_id": f"user_{i % 50:04d}",
                     "session_id": "sess_test", "timestamp": now, "database": "test",
                     "sql_text": f"SELECT {i}", "event_type": "query_submitted", "source": "noloss_test"}
            sent_ids.add(event["event_id"])
            producer.send_event(self.topics["raw"], event)
        self.assertEqual(producer.flush(), 0)
        self.assertEqual(producer.failed, 0)

        # 2) start the validator and crash it hard once ~30% is through
        #    (SIGKILL = no cleanup, no final commit, like a power cut)
        first = self._start_validator()
        watcher = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"watch-{uuid.uuid4().hex}",
                            "auto.offset.reset": "earliest", "enable.auto.commit": False})
        watcher.subscribe([self.topics["valid"]])
        seen, deadline = 0, time.monotonic() + 60
        while seen < N_EVENTS * 0.3 and time.monotonic() < deadline:
            seen += sum(1 for m in watcher.consume(1000, 0.2) if not m.error())
        first.send_signal(signal.SIGKILL)
        first.wait()
        watcher.close()
        print(f"\nkilled validator after ~{seen}/{N_EVENTS} events reached valid_events")

        # 3) restart; it must continue from the last committed offset
        second = self._start_validator("--max-idle", "10")
        second.wait(timeout=300)

        # 4) every event must be there exactly once by event_id (duplicates allowed, loss not)
        received_ids, total = self._count(self.topics["valid"], N_EVENTS)
        missing = sent_ids - received_ids
        duplicates = total - len(received_ids)
        print(f"after restart: received={len(received_ids)} missing={len(missing)} "
              f"duplicates={duplicates}")
        self.assertEqual(missing, set(), f"{len(missing)} events lost")


if __name__ == "__main__":
    unittest.main()
