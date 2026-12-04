# Gold performance report

Owner: member 6. Status: measured on simulated data (local run).

## Method

- **Pipeline:** `scripts/run_local_pipeline.py` runs the real code of each layer in one Spark session:
  Bronze parsing and quality, Silver cleaning, sessions, error-to-fix mining, the Gold fact
  (`aggregations.build_fact`), the PostgreSQL load (`load_postgres.load_fact`) and reconciliation.
  Kafka, MinIO and Delta are replaced by in-memory DataFrames; the PostgreSQL load is real.
- **Data:** 100,000 simulator events (seed 42, 5% broken, 2% duplicates, 3% late) plus 1,000 analyses by
  the real agent (LLM off), with approval events for 70% of the proposed corrections.
- **Machine:** cloud container, 2 vCPU, 7 GB RAM, Spark 3.5.1 `local[*]`, PostgreSQL 16 on the same machine.
- **Idempotency:** the same load was run several times on the same database.
- **Reconciliation:** per day, total / failed / fixed queries computed in Spark from Silver must equal
  `gold_daily_summary` in PostgreSQL.

## Results

| Step | Rows | Time |
|---|---:|---:|
| Simulate events | 101,317 lines | 8 s |
| Bronze + Silver (validation, parsing, dedup, masking, fingerprint) | 94,178 Silver rows | 37 s |
| Sessions + error-to-fix mining | 220 sessions, 44,081 failed queries, 30,149 pairs | 22 s |
| Gold fact build + PostgreSQL load (staging + upsert) | 93,861 fact rows | 7-8 s |

- **Load throughput:** about 12,000 fact rows per second, including the upsert of the dimensions.
- **Idempotency:** loading the same data twice leaves 93,861 rows. When the input changed (new agent
  events with new ids), the replace step deleted the 2,000 rows that were no longer in Silver, and
  the table matched Silver again.
- **Reconciliation:** 2 days checked, 0 mismatches. The unit tests also change one row in PostgreSQL and
  check that reconciliation reports it.
- **Dashboards:** all 21 panel queries (`scripts/build_dashboards.py --check`) ran on this data. The
  slowest took less than 100 ms on 94k rows (indexes on date, user, category and event time).

## Conclusion

- At this volume, Gold is the cheapest step. Silver (Python UDF for the fingerprint) and mining (self-join
  on session and database) cost more.
- Each run re-reads all of Silver. That is fine for a graduation-project data size. For millions of
  events per day, Gold should read only new Silver rows (Delta Change Data Feed) and replace only the
  days they touch. `backfill.py` already supports replacing a date range.
- The fact table is rewritten with upserts, so the dashboards stay readable during a load. The final
  move from staging into the star schema is one transaction.
