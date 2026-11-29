# Member 4: Silver layer

## Goal
Turn the raw Bronze data into clean, deduplicated, privacy-safe records.

## Your folders and files
- `src/sql_agent/pipeline/silver/`: clean job, dedupe, late events, privacy, fingerprint, quality
- `airflow/dags/silver_dag.py`
- `docs/cleaning_rules.md`
- `tests/unit/test_fingerprint.py` and `tests/integration/test_silver_idempotency.py`

## Start here
1. Write `clean_job.py` and document each rule in `docs/cleaning_rules.md` as you add it.
2. Add `dedupe.py` with MERGE on `event_id`.
3. Then privacy (reuse `mask_literals` from `agent.py`) and fingerprinting.

## Deliverables
- Silver clean tables
- Fingerprinting module
- Data quality report
- Cleaning rules document

## Definition of done
Run the Silver job twice. The second run must change nothing.
