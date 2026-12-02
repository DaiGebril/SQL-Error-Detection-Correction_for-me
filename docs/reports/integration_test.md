# Integration test report

Owner: member 2. Fill the "Result" column after each run.

| # | Test | How to run | Expected | Result |
|---|---|---|---|---|
| 1 | Stack starts with one command | `docker compose up -d --build` then `docker compose ps` | All services up; `kafka-init` and `minio-init` exited with code 0 | |
| 2 | Topics created from `topics.yaml` | `docker compose logs kafka-init` | `sql_queries`, `valid_events`, `dead_letter_queue`, `feedback_events` listed | |
| 3 | MinIO buckets created | MinIO console http://localhost:9001 | `bronze`, `silver`, `gold`, `quarantine` exist | |
| 4 | Schema matches the simulator | `pytest -q tests/unit/test_events.py` | All pass | |
| 5 | Valid / invalid routing | `python -m sql_agent.events.producer --file data/samples/events.jsonl` | ~4,723 in `valid_events`, ~277 in `dead_letter_queue` | |
| 6 | DLQ keeps original payload and reason | Open a DLQ message in Kafka UI | `original_payload`, `reasons`, `source_offset` present | |
| 7 | No message loss after a hard crash | `pytest -q -s tests/integration/test_no_message_loss.py` | `missing=0` | |
| 8 | Metrics visible | Grafana → Kafka Operations | Throughput, p95, lag, DLQ panels show data | |
| 9 | Bronze reads `valid_events` (member 3) | Member 3's streaming job | Row count in Bronze = count in `valid_events` (after dedup) | |
| 10 | CI green | GitHub Actions on the PR | `test` and `kafka-integration` jobs pass | |

## Notes
-
