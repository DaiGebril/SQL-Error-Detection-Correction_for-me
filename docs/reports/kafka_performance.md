# Kafka performance report

Run on 2026-12-02 12:54 with `python scripts/kafka_bench.py --events 20000 --rate 1000`.

Setup: single Kafka broker (KRaft, Docker), `sql_queries` 6 partitions, one validator instance,
producer with `acks=all` and idempotence on.

| Metric | Value |
|---|---|
| Events produced | 20,000 |
| Target produce rate | 1,000/s |
| Actual produce rate | 1,000/s |
| End-to-end throughput (sql_queries -> valid_events) | 952/s |
| Events received in valid_events | 20,000 |
| Latency p50 | 295 ms |
| Latency p95 | 480 ms |
| Latency p99 | 501 ms |
| Max consumer lag seen | 501 messages |
| Consumer lag at end | 0 messages |

How each number is measured:
- **Throughput**: events found in `valid_events` divided by total run time.
- **Latency**: time the event was written to `sql_queries` (header `src_ts`) to time it was written to `valid_events`.
- **Lag**: end offset of `sql_queries` minus the validator group's committed offset.
