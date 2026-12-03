# Integration test report

Owner: member 2. Fill the "Result" column after each run.

| # | Test | How to run | Expected | Result |
|---|---|---|---|---|
| 1 | Stack starts with one command | `docker compose up -d --build` then `docker compose ps` | All services up; `kafka-init` and `minio-init` exited with code 0 | pass |
| 2 | Topics created from `topics.yaml` | `docker compose logs kafka-init` | `sql_queries`, `valid_events`, `dead_letter_queue`, `feedback_events` listed | pass |
| 3 | MinIO buckets created | MinIO console http://localhost:9001 | `bronze`, `silver`, `gold`, `quarantine` exist | pass |
| 4 | Schema matches the simulator | `pytest -q tests/unit/test_events.py` | All pass | pass (17 passed) |
| 5 | Valid / invalid routing | `python -m sql_agent.events.producer --file data/samples/events.jsonl` | ~4,723 in `valid_events`, ~277 in `dead_letter_queue` | pass: sample pushed twice, so 2 x 4,723 + 20,000 benchmark = 29,446 valid; 2 x 277 = 554 in DLQ (exact match) |
| 6 | DLQ keeps original payload and reason | Open a DLQ message in Kafka UI | `original_payload`, `reasons`, `source_offset` present | pass |
| 7 | No message loss after a hard crash | `pytest -q -s tests/integration/test_no_message_loss.py` | `missing=0` | pass: received=20000 missing=0 duplicates=0 (docs/reports/noloss_output.txt) |
| 8 | Metrics visible | Grafana → Kafka Operations | Throughput, p95, lag, DLQ panels show data | pass (validator /metrics + Prometheus + Grafana) |
| 9 | Bronze reads `valid_events` (member 3) | Member 3's streaming job | Row count in Bronze = count in `valid_events` (after dedup) | pass: BRONZE_TOTAL=4723, BRONZE_DISTINCT_EVENT_ID=4642 (5k sample: 4723 valid + 277 DLQ = 5000; 0 lost) |
| 10 | CI green | GitHub Actions on the PR | `test` and `kafka-integration` jobs pass | pass (test + kafka-integration green) |

## Notes
-
