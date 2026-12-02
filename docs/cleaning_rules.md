# Silver Cleaning Rules

Owner: member 4. Job: src/sql_agent/pipeline/silver/clean_job.py

## Input and output
- Input: the Bronze Delta table at s3a://bronze/events (MinIO). Bronze already parsed the JSON and kept the original line in raw_json.
- Output: the Silver Delta table (silver_delta, updated with MERGE on event_id), silver_out.parquet (clean events), quarantine_spark.jsonl (rejected rows with a reason), and metrics.json (quality numbers).

## Rejection rules (row goes to quarantine)
1. The row is flagged as corrupt: invalid_json. Bronze already parses the JSON, so this flag stays empty when reading Bronze.
2. A required field is missing: missing_ plus the field name.
3. A required field is empty: bad_ plus the field name. Checking that each field has the right type is done earlier, by the schema validation on the Kafka side and by Bronze.
4. The timestamp cannot be parsed: bad_timestamp.
5. sql_text is longer than 10000 characters: sql_too_long.
Required fields: event_id, user_id, session_id, timestamp, database, sql_text. In Bronze the timestamp column is called event_timestamp and the job renames it to timestamp.

## Cleaning rules (row goes to Silver)
1. Deduplication: rows with the same event_id are reduced to one. The row with the lowest line_id is kept. line_id is a number the job gives each row when it reads Bronze.
2. Privacy: user_id is never stored. It is replaced by user_hash, the first 16 characters of SHA-256 of a salt plus the user_id. The salt comes from the SILVER_SALT environment variable.
3. Types: timestamp becomes a real timestamp (event_ts) in UTC.
4. The database name and the sql_dialect are converted to lowercase.
5. SQL masking: string values and numbers inside sql_text are replaced with a question mark and saved as sql_masked. The original sql_text is not kept in Silver.
6. Fingerprint: the SQL is parsed with sqlglot (PostgreSQL dialect), literal values become placeholders, and the result is hashed with SHA-256 (first 16 characters). If parsing fails, the masked lowercase text is hashed instead and parsed_ok is false.
7. Late events: an event is marked is_late if its timestamp is more than 10 minutes older than the latest timestamp seen before it.
8. Merge: the Silver rows are written to the Delta table with MERGE on event_id, so running the job again updates existing rows and does not add new copies.

## Silver columns
event_id, user_hash, session_id, event_ts, database, sql_dialect, sql_masked, fingerprint, parsed_ok, is_late.

## Idempotency
Running the job twice on the same Bronze input gives the same result. Tested on 62153 Bronze rows: the Silver Delta table held 62153 rows after both runs.
Output format: Spark writes silver_out.parquet as a folder of part files, not a single file. Read it as a folder, for example spark.read.parquet("silver_out.parquet"). The Delta table path can be changed with the SILVER_DELTA_PATH environment variable.