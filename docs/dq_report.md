# Silver Data Quality Report

Source: metrics printed by clean_job.py, run on the real Bronze Delta table (s3a://bronze/events, loaded by the historical loader).

## Summary
- Input lines: 62153
- Rejected (quarantine): 0 rows, 0.0 percent
- Valid rows: 62153
- Duplicates removed: 0 rows, 0.0 percent of valid rows
- Silver rows written: 62153 (100 percent of the input)

## Quality indicators
- Parse failures: 16115 Silver rows (25.93 percent) could not be parsed by sqlglot. They still get a fingerprint from the masked text, and parsed_ok is false.
- Distinct fingerprints: 60801 different query shapes.
- Distinct users: 3224 (hashed, original ids are not stored).
- Late events: 0 rows. The historical loader sets the event time to the load time, so no event arrives behind the latest one.

## Performance
- The whole job (read Bronze, clean, write Silver, MERGE into Delta) took about 68 seconds for 62153 rows. Writing the Silver parquet alone took about 30 seconds.
- Estimated time per million rows: about 1090 seconds. This is an estimate from one run on a laptop. It does not include Spark start-up, and a larger run may scale differently.

## Reliability
- Idempotency test: the Silver Delta table was deleted, then the job was run twice on the same Bronze input. The Delta table held 62153 rows after both runs. The MERGE on event_id did not add duplicates.

## Notes
- Rejection reasons for any quarantined row are written to quarantine_spark.jsonl. This run had none.
- An earlier run on a 5000-line sample file (events.jsonl) was built to contain bad rows on purpose. It had 277 rejected rows and 81 duplicates.
- The historical loader writes sql_dialect as postgres for every row, so dialect normalization currently lowercases one value.