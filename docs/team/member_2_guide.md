# Member 2 guide: Kafka, infrastructure and integration

How the Kafka layer works: every file member 2 owns, what it does, and how to run it.

---

## 1. The big picture

```
simulator / web app
        │  (JSON lines, some broken on purpose)
        ▼
  ┌─────────────┐     validator      ┌──────────────┐
  │ sql_queries │ ─────────────────► │ valid_events │ ──► Spark Bronze (member 3)
  └─────────────┘         │          └──────────────┘
                          │
                          ▼
                 ┌───────────────────┐
                 │ dead_letter_queue │  (bad events + reason, never lost)
                 └───────────────────┘

  feedback_events: user approved / rejected a correction (member 6 writes it)
```

Member 2 owns everything between "an event exists" and "Spark can read a clean event".

---

## 2. Kafka words you must know

| Word | Meaning in this project |
|---|---|
| Broker | The Kafka server. We run one, in Docker. |
| KRaft | Kafka managing itself without ZooKeeper (the modern mode). |
| Topic | A named log of messages, e.g. `sql_queries`. |
| Partition | A topic is split in parts so many consumers can read in parallel. `sql_queries` has 6. |
| Key | Decides the partition. We use `user_id`, so one user's events stay **in order**. |
| Offset | The position of a message inside a partition (0, 1, 2, ...). |
| Consumer group | Consumers sharing work. Kafka remembers the **committed offset** per group. |
| Commit | "I finished everything up to offset X." After a crash, the group restarts from X. |
| Lag | Messages written but not yet processed = end offset − committed offset. |
| DLQ | Dead Letter Queue: a topic for events we could not process, kept with the reason. |

---

## 3. Files, one by one (What / How / Why)

### `docker-compose.yml`
- **What:** starts the whole platform with `docker compose up -d`.
- **How:** Kafka (KRaft), `kafka-init` (creates topics then exits), Kafka UI, the validator,
  kafka-exporter, PostgreSQL, MinIO + `minio-init` (creates the 4 buckets), Prometheus, Grafana.
  Containers reach Kafka at `kafka:29092`; your laptop uses `localhost:9092` (two listeners).
- **Why:** one command for the whole team; nobody installs Kafka by hand.

### `infra/kafka/topics.yaml` + `infra/kafka/create_topics.sh`
- **What:** the 4 topics and their settings; the script creates them.
- **How:** `awk` reads the YAML, then `kafka-topics.sh --create --if-not-exists` for each.
  Auto topic creation is turned **off** in Kafka, so a typo in a topic name fails loudly instead of
  silently creating a wrong topic.
- **Why:** topics are defined in one file, in git, not clicked in a UI.

### `schemas/query_event.schema.json`
- **What:** the contract: which fields an event must have and their types.
- **How:** JSON Schema. Required: `event_id, user_id, session_id, timestamp, database, sql_text`.
  `additionalProperties: false` rejects unknown fields.
- **Why:** it was out of sync with member 1's simulator (it said `query`, the simulator sends `sql_text`),
  so **every** event failed. It now matches the simulator; `tests/unit/test_events.py` checks both
  stay in sync.

### `src/sql_agent/events/validation.py`
- **What:** `validate(raw_bytes) -> (event, errors)`.
- **How:** decode → parse JSON → JSON Schema → extra check that `timestamp` is a real date with a timezone
  (JSON Schema does not check dates by default).
- **Why:** bad data is stopped at the door, before it reaches the data lake.

### `src/sql_agent/events/producer.py`
- **What:** sends events to Kafka. Also a CLI to push a JSONL file.
- **How:** `acks=all` (broker confirms only when the write is safe), `enable.idempotence=True`
  (producer retries never create duplicates), key = `user_id`, small batching (`linger.ms=5`) and
  `lz4` compression for speed.
- **Why:** the producer must never lose or double-write an event.

### `src/sql_agent/events/consumer.py` (the most important file)
- **What:** a base class every consumer can reuse.
- **How:** `enable.auto.commit=False`. The loop is:
  **poll batch → process each → `producer.flush()` → `commit()`**.
  If the process dies anywhere before `commit()`, Kafka gives the same batch again on restart.
- **Why:** this is **at-least-once delivery**: no message is ever lost; at worst a message is processed
  twice. Duplicates are removed later in Silver by `MERGE` on `event_id` (member 4).
  Exactly-once would need Kafka transactions end to end, which is heavier and not needed when the
  next layer is idempotent.

### `src/sql_agent/events/validator.py`
- **What:** the running service: `sql_queries` → `valid_events` or `dead_letter_queue`.
- **How:** subclass of `BaseConsumer`. Valid events keep their original bytes and get a header
  `src_ts` (when they entered Kafka) to measure latency.
- **Why:** separates "is this data well-formed?" from the processing jobs downstream.

### `src/sql_agent/events/dlq.py`
- **What:** builds the DLQ record.
- **How:** keeps the **original payload** (even broken JSON), the reasons, the stage
  (`validation` or `processing`), source topic/partition/offset, attempts and time. `replay()` sends
  the originals back after a fix.
- **Why:** nothing is silently dropped, and every failure can be explained and replayed.

### `src/sql_agent/events/retry.py`
- **What:** retry with exponential backoff.
- **How:** only `TransientError` is retried (0.2 s, 0.4 s, 0.8 s ... with ±20% jitter, max 3 tries),
  then the event goes to the DLQ. Bad data is **never** retried: it would fail the same way.
- **Why:** survive short outages without blocking the whole partition forever.

### `src/sql_agent/events/metrics.py` + Prometheus + Grafana
- **What:** throughput, DLQ count, end-to-end latency histogram, consumer lag.
- **How:** the validator exposes `:8001/metrics`; kafka-exporter exposes topic offsets and group lag;
  Prometheus scrapes both every 15 s; Grafana dashboard **Kafka Operations** shows them.
  p95 is `histogram_quantile(0.95, ...)` over the latency histogram.
- **Why:** you cannot claim "real-time" without measuring it.

### `tests/integration/test_no_message_loss.py` (definition of done)
- **What:** proves no message is lost after a crash.
- **How:** creates temporary topics, sends 20,000 events, starts the validator, **kills it with SIGKILL**
  (no cleanup, like a power cut) after ~30% is through, restarts it, then checks every `event_id`
  arrived in `valid_events`. Reports missing (must be 0) and duplicates (allowed).
- **Why:** this is the claim the whole design rests on.

### `scripts/kafka_bench.py`
- **What:** the performance report.
- **How:** produces N events at a fixed rate, reads `valid_events`, computes throughput,
  p50/p95/p99 latency, and lag; writes `docs/reports/kafka_performance.md`.

### `.github/workflows/ci.yml`
- **What:** on every push / PR: lint (`ruff`), compile check, unit tests; a second job starts a real
  Kafka in GitHub Actions and runs the no-loss test.

---

## 4. How to run (WSL terminal, inside the repo)

```bash
source .venv/bin/activate
pip install -e ".[dev]"

# unit tests (no Kafka needed)
pytest -q tests/unit/test_events.py

# start everything
docker compose up -d --build
docker compose ps                     # kafka-init and minio-init show "exited (0)" = good
docker compose logs kafka-init        # should list the 4 topics

# push the simulator sample through the pipeline
python -m sql_agent.events.producer --file data/samples/events.jsonl --rate 500
#   expected: about 4,723 in valid_events and 277 in dead_letter_queue

# look at it
#   Kafka UI   http://localhost:8081  -> Topics -> message counts, consumer group lag
#   Grafana    http://localhost:3000  (admin / admin) -> SQL Platform -> Kafka Operations

# definition of done
pytest -q -s tests/integration/test_no_message_loss.py

# performance report
python scripts/kafka_bench.py --events 50000 --rate 1000

# stop (add -v to also delete the data)
docker compose down
```
