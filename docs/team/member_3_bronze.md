# Member 3: Data lake and Bronze

## Goal
Store the raw events in the Bronze layer with Spark and Delta Lake, and make recovery safe.

## Your folders and files
- `src/sql_agent/pipeline/bronze/`: streaming job, historical loader, quality, maintenance, metrics
- `infra/minio/buckets.sh`: creates the buckets (already written)
- `airflow/dags/bronze_dag.py`

## Start here
1. Run `infra/minio/buckets.sh` against a MinIO container.
2. Write `streaming_job.py` with checkpointing, reading `sql_queries` from Kafka.
3. Then `historical_loader.py` for the batch data.

## Deliverables
- MinIO storage with four buckets
- Bronze layer and streaming job
- Historical loader
- Recovery demo and time travel demo (`docs/reports/`)

## Definition of done
Kill Spark during a run, restart it from the checkpoint, and confirm there are no lost or duplicated rows.
