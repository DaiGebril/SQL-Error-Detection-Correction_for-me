# Member 2: Kafka, infrastructure and integration

## Goal
Run the whole platform with one command, and make sure events flow without loss.

## Your folders and files
- `docker-compose.yml`: PostgreSQL, Kafka, MinIO, Airflow, Grafana, Prometheus (currently empty; you complete it)
- `infra/kafka/topics.yaml`: topics (already written)
- `schemas/query_event.schema.json`: event contract (already written, shared by everyone)
- `src/sql_agent/events/`: producer, consumer, validation, DLQ, retry
- `.github/workflows/ci.yml`: CI (already written)
- `monitoring/prometheus/prometheus.yml`: Prometheus (already written)
- `tests/integration/test_no_message_loss.py`

## Start here
1. Bring up Kafka alone in `docker-compose.yml` and create the topics from `topics.yaml`.
2. Write `producer.py`, then `consumer.py`, and send a test event through them.
3. Add `validation.py` and `dlq.py`, then retry.

## Rules for the team
- You own the shared files: `pyproject.toml`, `requirements.txt`, `docker-compose.yml`. Others ask you for changes.
- If the event schema must change, tell the team first, because members 1, 3 and 4 depend on it.

## Deliverables
- Kafka infrastructure, validation and DLQ
- `docker compose up` brings the stack up
- Kafka performance report (`docs/reports/kafka_performance.md`)
- Integration test report (`docs/reports/integration_test.md`)

## Definition of done
Stop the consumer, restart it, and confirm no message is lost.
