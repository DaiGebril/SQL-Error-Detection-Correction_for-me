"""Prometheus metrics for the validator. Prometheus scrapes http://<host>:8001/metrics.

Owner: member 2

- events_total{result}        -> throughput (rate() in Grafana)
- dlq_total{stage}            -> how many events were parked
- e2e_latency_seconds         -> histogram; p95 = histogram_quantile(0.95, ...)
- consumer_lag_messages       -> messages waiting in sql_queries
"""
from prometheus_client import Counter, Gauge, Histogram, start_http_server


class Metrics:
    def __init__(self):
        self.events = Counter("validator_events_total", "Events validated", ["result"])
        self.dlq = Counter("validator_dlq_total", "Events sent to the DLQ", ["stage"])
        self.latency = Histogram(
            "validator_e2e_latency_seconds", "Time from sql_queries to valid_events",
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
        self.lag = Gauge("validator_consumer_lag_messages", "Messages not yet consumed")

    @classmethod
    def start(cls, port):
        metrics = cls()
        start_http_server(port)
        return metrics
