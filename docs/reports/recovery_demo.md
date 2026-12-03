# Bronze Recovery Demo (Checkpoint Restart)

Owner: member 3

## Goal
Verify that killing `spark-bronze` mid-stream and restarting it from `s3a://bronze/_checkpoints/valid_events` causes **zero lost rows** and **zero missing offsets** (distinct `event_id` count in Bronze == distinct `event_id` count in `valid_events`).

## Steps to Run (requires Docker)
1. Start the stack:
   ```bash
   docker compose up -d --build
   ```
2. Push 5,000 events from Member 1's simulator:
   ```bash
   python -m sql_agent.events.producer --file data/samples/events.jsonl --rate 500
   ```
3. Kill Spark mid-run, then restart it:
   ```bash
   docker compose kill spark-bronze
   docker compose start spark-bronze
   ```
4. Compare distinct `event_id` count in `s3a://bronze/events` against `valid_events` in Kafka UI (`http://localhost:8081`).

## Status & Observed Results (2026-12-02)
- **Passed** on local Docker stack:
  - Pushed 5,000 events from `data/samples/events.jsonl` at 500 events/s (`sent=5000 delivered=5000 failed=0`: 4,723 valid -> `valid_events`, 277 intentional malformed -> `dead_letter_queue`).
  - `spark-bronze` ingested **4,723** valid events into `s3a://bronze/events` (`batch=1 valid=446`, `batch=2 valid=4277`, `quarantined=0`).
  - Killed `spark-bronze` (`docker compose kill spark-bronze`) and restarted (`docker compose start spark-bronze`) from `s3a://bronze/_checkpoints/valid_events`.
  - Post-recovery Delta table check: `BRONZE_TOTAL=4723`, `BRONZE_DISTINCT_EVENT_ID=4642` (81 intentional simulator duplicates preserved raw in Bronze for Silver deduplication, **0 lost rows**, **0 restart duplicates**).
