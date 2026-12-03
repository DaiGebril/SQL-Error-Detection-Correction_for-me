# Silver Cleaning Rules

Owner: member 4. Job: src/sql_agent/pipeline/silver/clean_job.py

## Input and output
- Input: the Bronze Delta table at s3a://bronze/events (MinIO). Bronze already parsed the JSON and kept the original line in raw_json.
- Output: the Silver Delta table at s3a://silver/events (MinIO, updated with MERGE on event_id), the quarantine Delta table at s3a://quarantine/silver_events (rejected rows with a reason, rewritten on each run), and metrics.json (quality numbers). A plain Parquet copy is written only when SILVER_PARQUET_PATH is set.
- Run: `python -m sql_agent.pipeline.silver.clean_job` from the project root. SILVER_SALT must be set (in .env or the environment), otherwise the job stops.

## Rejection rules (row goes to quarantine)
1. The row is flagged as corrupt: invalid_json. Bronze already parses the JSON, so this flag stays empty when reading Bronze.
2. A required field is missing: missing_ plus the field name.
3. A required field is empty: bad_ plus the field name. Checking that each field has the right type is done earlier, by the schema validation on the Kafka side and by Bronze.
4. The timestamp cannot be parsed: bad_timestamp.
5. sql_text is longer than 10000 characters: sql_too_long.
Required fields: event_id, user_id, session_id, timestamp, database, sql_text. In Bronze the timestamp column is called event_timestamp and the job renames it to timestamp.

## Cleaning rules (row goes to Silver)
1. Deduplication: rows with the same event_id are reduced to one. The copy that reached Bronze first is kept (lowest ingest_ts, then Kafka partition and offset).
2. Privacy: user_id is never stored. It is replaced by user_hash, the first 16 characters of SHA-256 of a salt plus the user_id. The salt comes from the SILVER_SALT environment variable. There is no default salt: a salt written in the code would be public, and then the hashes could be reversed by hashing known user ids.
3. Types: timestamp becomes a real timestamp (event_ts) in UTC.
4. The database name and the sql_dialect are converted to lowercase.
5. SQL masking: string values and numbers inside sql_text are replaced with a question mark and saved as sql_masked. The original sql_text is not kept in Silver. The agent's corrected SQL is masked the same way (corrected_sql_masked), and values quoted in error messages are masked too (error_message_masked).
6. Fingerprint: the SQL is parsed with sqlglot (PostgreSQL dialect), literal values become placeholders, and the result is hashed with SHA-256 (first 16 characters). If parsing fails, the masked lowercase text is hashed instead and parsed_ok is false.
7. Late events: an event is marked is_late when it reached Bronze (ingest_ts) more than 10 minutes after it happened (event_ts). Change the limit with SILVER_LATE_MINUTES. Historical loads replay old data on purpose and are never late. The rule is computed per row; the old rule used a window without partitionBy, which puts all data on one Spark task.
8. Errors: has_error is true when the event has a SQLSTATE, an error message, or error categories from the agent. Silver keeps sqlstate and the agent's analysis fields so Gold can compute error rates and correction success.
9. Merge: the Silver rows are written to the Delta table with MERGE on event_id, so running the job again updates existing rows and does not add new copies.

## Silver columns
event_id, user_hash, session_id, event_ts, ingest_ts, database, sql_dialect, event_type, source, sql_masked, fingerprint, parsed_ok, is_late, has_error, sqlstate, error_message_masked, execution_time_ms, request_id, analysis_status, error_categories, validation_status, retries_used, confidence, corrected_sql_masked, approved.

## Idempotency
Running the job twice on the same Bronze input gives the same result. Tested on 62153 Bronze rows: the Silver Delta table held 62153 rows after both runs.
Paths can be changed with SILVER_DELTA_PATH, SILVER_QUARANTINE_PATH, BRONZE_TABLE_PATH and SILVER_METRICS_PATH. Unit tests for these rules: tests/unit/test_silver_transform.py (needs PySpark).

Known limit: each run re-reads all of Bronze. For large data, read only new Bronze rows (Delta Change Data Feed, or a streaming read with trigger availableNow).