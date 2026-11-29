# Member 6: Gold, serving and dashboards

## Goal
Build the analytics layer, the API, and the dashboards that users see.

## Your folders and files
- `sql/gold/star_schema.sql`: star schema (already written)
- `src/sql_agent/pipeline/gold/`: aggregations, PostgreSQL load, reconciliation, backfill
- `src/sql_agent/llm/`: explainer (move LLM calls from `agent.py`) and templates (already written)
- `src/sql_agent/api/`: FastAPI app, routes, schemas
- `monitoring/grafana/dashboards/`: two dashboards
- `airflow/dags/gold_dag.py`
- `docs/reports/gold_performance.md`

## Start here
1. Create the star schema in PostgreSQL with `sql/gold/star_schema.sql`.
2. Write `aggregations.py` and `load_postgres.py`.
3. Then the API: `POST /analyze` calling `agent.analyze`.
4. Build the Grafana dashboards last.

## Deliverables
- Gold data model
- PostgreSQL serving database
- Two Grafana dashboards (business and my mistakes)
- FastAPI with the LLM module (and templates as a fallback)
- Idempotency and backfill report

## Definition of done
Running the Gold job twice gives the same numbers, and reconciliation matches a manual calculation.
