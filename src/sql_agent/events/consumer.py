"""Base consumer: poll a batch, process it, make sure outputs are delivered, THEN commit offsets.

Owner: member 2

Why this order matters (at-least-once delivery):
    poll -> process -> producer.flush() -> commit
If the process dies before commit, Kafka re-delivers the batch on restart, so nothing is lost.
The price is possible duplicates, which Silver removes with MERGE on event_id.
"""
import signal
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from . import settings
from .dlq import build_dlq_record, encode
from .retry import RetryExhausted, call_with_retry


def consumer_config(group_id, **overrides):
    config = {
        "bootstrap.servers": settings.BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "enable.auto.commit": False,        # we commit ourselves, only after success
        "auto.offset.reset": "earliest",    # a new group starts from the beginning
        "session.timeout.ms": 10000,        # a crashed consumer is dropped after 10 s, not 45 s
        "isolation.level": "read_committed",
    }
    config.update(overrides)
    return config


class BaseConsumer:
    """Subclass and implement handle(msg). Use self.producer to write outputs."""

    batch_size = 500
    poll_timeout_s = 1.0
    lag_every_s = 10.0

    def __init__(self, topics, group_id, producer, dlq_topic=settings.TOPIC_DLQ, metrics=None):
        self.topics = list(topics)
        self.group_id = group_id
        self.producer = producer
        self.dlq_topic = dlq_topic
        self.metrics = metrics
        self.consumer = Consumer(consumer_config(group_id))
        self.running = False
        self.processed = 0
        self._last_lag = 0.0

    # ---- to implement in subclasses -------------------------------------------------
    def handle(self, msg):
        raise NotImplementedError

    # ---- loop -----------------------------------------------------------------------
    def stop(self, *_):
        self.running = False

    def run(self, max_idle_s=None, max_messages=None):
        """Runs until stop(), SIGINT/SIGTERM, max_idle_s with no messages, or max_messages."""
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)
        self.consumer.subscribe(self.topics)
        self.running = True
        idle_since = time.monotonic()
        try:
            while self.running:
                batch = self.consumer.consume(self.batch_size, self.poll_timeout_s)
                batch = [m for m in batch if not self._is_noise(m)]
                if batch:
                    for msg in batch:
                        self._process_one(msg)
                    self._finish_batch()
                    idle_since = time.monotonic()
                elif not self.consumer.assignment():
                    idle_since = time.monotonic()   # still joining the group: not idle yet
                elif max_idle_s is not None and time.monotonic() - idle_since > max_idle_s:
                    break
                if max_messages is not None and self.processed >= max_messages:
                    break
                self._maybe_report_lag()
        finally:
            self.close()

    def _is_noise(self, msg):
        err = msg.error()
        if err is None:
            return False
        if err.code() == KafkaError._PARTITION_EOF:
            return True
        raise KafkaException(err)

    def _process_one(self, msg):
        try:
            _, attempts = call_with_retry(self.handle, msg)
        except RetryExhausted as exc:
            self.to_dlq(msg, [f"processing: {exc.last_error}"], "processing", attempts=exc.attempts)
        except Exception as exc:  # a bug or a permanent problem: park the event, keep going
            self.to_dlq(msg, [f"processing: {type(exc).__name__}: {exc}"], "processing")
        self.processed += 1

    def _finish_batch(self):
        remaining = self.producer.flush(30)
        if remaining:
            # outputs not confirmed -> do NOT commit; the batch will be re-read after restart
            raise RuntimeError(f"{remaining} output messages not delivered; not committing")
        self.consumer.commit(asynchronous=False)

    def to_dlq(self, msg, reasons, stage, attempts=1):
        record = build_dlq_record(msg.value(), reasons, stage, msg.topic(), msg.partition(),
                                  msg.offset(), attempts)
        self.producer.send_raw(self.dlq_topic, encode(record), key=msg.key())
        if self.metrics:
            self.metrics.dlq.labels(stage=stage).inc()

    # ---- lag ------------------------------------------------------------------------
    def lag(self):
        """Messages still waiting = high watermark - our position, summed over our partitions."""
        total = 0
        for tp in self.consumer.assignment():
            _, high = self.consumer.get_watermark_offsets(tp, timeout=5)
            pos = self.consumer.position([TopicPartition(tp.topic, tp.partition)])[0].offset
            total += max(0, high - pos) if pos >= 0 else high
        return total

    def _maybe_report_lag(self):
        if not self.metrics or time.monotonic() - self._last_lag < self.lag_every_s:
            return
        self._last_lag = time.monotonic()
        self.metrics.lag.set(self.lag())

    def close(self):
        try:
            self.producer.flush(30)
        finally:
            self.consumer.close()  # leaves the group cleanly so partitions move fast
