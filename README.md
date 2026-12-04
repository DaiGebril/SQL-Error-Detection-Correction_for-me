# Intelligent SQL Error Detection & Correction

> An AI-powered SQL debugging platform. It reads a broken query, finds the error, explains it in plain language, proposes a fix, and **proves the fix works** by re-running it against a read-only database. Behind the assistant sits a data engineering pipeline (Kafka, MinIO, Spark) that stores every query and error for analytics and model training.

A graduation project by a six-member team.

---

## Table of contents

- [The problem](#the-problem)
- [What the platform does](#what-the-platform-does)
- [Example](#example)
- [Architecture](#architecture)
- [The agent](#the-agent)
- [Error categories](#error-categories)
- [Results](#results)
- [Quick start](#quick-start)
- [Using the platform](#using-the-platform)
- [Configuration](#configuration)
- [Project structure](#project-structure)
- [Data pipeline (Medallion)](#data-pipeline-medallion)
- [Safety](#safety)
- [Testing](#testing)
- [Project status](#project-status)
- [Limitations](#limitations)
- [Team](#team)
- [Contributing](#contributing)

---

## The problem

SQL errors are common, and the messages databases return are hard to understand:

```sql
SELECT name, salary
FROM employees
WHERE department_id = 10
GROUP BY name;
```

```
ERROR: column "salary" must appear in the GROUP BY clause
       or be used in an aggregate function
```

Beginners often cannot tell what to change. Experienced developers still lose time on typos, wrong JOINs, and aggregation mistakes. This platform turns the error into an explanation and a checked fix.

## What the platform does

| Step | What happens |
|---|---|
| **Understand** | Parses the query with SQLGlot and extracts tables, columns, JOINs, and GROUP BY |
| **Check the schema** | Compares every table and column with the schema and suggests the closest real name |
| **Detect** | Applies structural rules (JOIN without ON, missing GROUP BY columns) and runs the query read-only |
| **Classify** | Assigns one of nine error categories, with a severity |
| **Explain** | Writes a beginner-friendly explanation (LLM, or ready-made templates as fallback) |
| **Correct** | Fixes misspelled names from the schema, adds missing GROUP BY columns, or asks an LLM for a fix |
| **Verify** | Re-parses, re-checks the schema, re-executes the fix, and compares with expected rows when given |
| **Report** | Returns a status (`fixed_verified`, `fixed_unverified`, `needs_clarification`, `unresolved`, ...) and a confidence score computed from evidence |

The platform never claims a fix is correct without checking it, and it never applies a change without the user's approval.

## Example

Input:

```sql
SELECT name, salary FROM employees WHERE department_id = 10 GROUP BY name
```

Database message: `column "salary" must appear in the GROUP BY clause or be used in an aggregate function`

Output:

| Field | Value |
|---|---|
| Error detected | `salary` is selected but not grouped |
| Category | Aggregation |
| Severity | High |
| Suggested fix | `SELECT name, salary FROM employees WHERE department_id = 10 GROUP BY name, salary` |
| Validation | Verified (parsed, schema-checked, executed read-only) |

Misspelled names are fixed the same way:

```python
from sql_agent.agent import analyze

report = analyze("SELECT nme FROM customers WHERE city = 'Cairo'")
print(report.status)                 # fixed_verified
print(report.corrections[0].sql)     # SELECT name FROM customers WHERE city = 'Cairo'
```

## Architecture

The platform has two halves connected by events. The core answers the user right away. The data platform stores history asynchronously, so a slow Spark job never slows down a user's request.

```mermaid
flowchart LR
    U[User / Web App] --> API[FastAPI]
    API --> AG[LangGraph Agent]
    AG --> DB[(Read-only database)]
    AG --> LLM[LLM: explain and fix]
    AG --> R[Report to user]

    API -. event .-> K[[Kafka: sql_queries]]
    K --> C1[Storage consumer]
    K --> C2[AI audit consumer]
    K --> C3[Analytics consumer]
    C1 --> B[(MinIO Bronze)]
    B --> S[(Silver: cleaned)]
    S --> G[(Gold: star schema)]
    G --> PG[(PostgreSQL)]
    PG --> GR[Grafana dashboards]
    S --> ML[ML classifier]
```

| Layer | Technology | Purpose |
|---|---|---|
| Interface | Streamlit and FastAPI (`/analyze`, `/approve`) | User input and results |
| Agent | LangGraph, SQLGlot, SQLAlchemy | Analysis, correction, verification |
| Language model | Groq, Llama 3.3 70B (optional) | Explanations and fixes for cases rules cannot handle |
| Streaming | Apache Kafka | Decouples the API from storage and analytics |
| Storage | MinIO, Delta Lake (Parquet) | Bronze, Silver, Gold data lake |
| Processing | Apache Spark | Cleaning, deduplication, aggregation, features |
| Serving | PostgreSQL, Grafana | Analytics dashboards |
| ML | scikit-learn (TF-IDF + Logistic Regression), CodeBERT | Error type classification |
| Orchestration | Apache Airflow | Scheduling the pipeline jobs |
| Operations | Docker Compose, Prometheus, GitHub Actions | Running, monitoring, and testing everything |

## The agent

The agent is a LangGraph state machine. Each node does one job and passes a shared state forward.

```mermaid
flowchart TD
    A[input_check] -->|rejected| Z[report]
    A --> B[understand]
    B --> C[inspect_schema]
    C --> D[detect]
    D --> E[execute read-only]
    E --> F[classify]
    F -->|no errors| Z
    F -->|suspected logic error, no expectation| G[ask_clarify]
    G --> Z
    F --> H[explain]
    H --> I[fix]
    I --> J[verify]
    J -->|failed and retries left| I
    J --> Z
```

Two design rules shape the agent:

1. **Rules first, language model second.** Syntax, schema, and structure problems are found deterministically. The LLM is used only where rules cannot fix the problem, and every LLM output is verified before it is shown.
2. **Honest status.** If a fix cannot be verified, the report says so (`fixed_unverified`) instead of guessing. Confidence is a weighted sum of evidence (parse 0.2, schema 0.2, execution 0.3, expected rows 0.3), capped at 0.7 when no expected rows are given.

## Error categories

| Category | Example | Detected by | Fix |
|---|---|---|---|
| Syntax | `SELECT name FROM customers WHERE` | SQLGlot parser | LLM |
| Table | `FROM custumers` | Schema inspector | Closest name from schema |
| Column | `SELECT nme FROM customers` | Schema inspector, database message | Closest name from schema |
| JOIN | `JOIN orders o` with no `ON` | AST rules | LLM |
| Aggregation | `SELECT city, name, COUNT(*) ... GROUP BY city` | AST rules, database message | Add missing columns to GROUP BY |
| Data type | Comparing a number with text | Database message (PostgreSQL) | LLM |
| Constraint | Duplicate key or foreign key violation | Database message | Explained only (no writes are executed) |
| Logical | Query runs but returns no rows, or rows differ from expected | Expected rows, empty-result check | Clarification question or LLM |
| Runtime | Any other database error | Database message | Explained |

## Results

Measured on 46 labelled queries generated from valid seed queries (`scripts/run_eval.py`). The language model is turned off, so the numbers are reproducible and free.

| Category | Queries | Detected | Recall |
|---|---|---|---|
| Syntax | 10 | 10 | 100% |
| Table | 10 | 10 | 100% |
| Column | 10 | 10 | 100% |
| JOIN | 1 | 1 | 100% |
| Aggregation | 3 | 3 | 100% |
| Data type | 2 | 0 | 0% (see limitations) |

- **False positives on valid queries: 0 of 10.**
- **Overall accuracy: 96%.**

The sample for JOIN is small (one query), so treat that number as indicative only.

## Quick start

Requirements: Python 3.10 or newer, Git.

```bash
git clone https://github.com/Sarahhh005/Intelligent-SQL-Error-Detection-Correction.git
cd Intelligent-SQL-Error-Detection-Correction

python -m venv .venv
source .venv/bin/activate            # Windows PowerShell: .venv\Scripts\Activate.ps1

pip install -e ".[dev]"
cp .env.example .env                 # optional: add GROQ_API_KEY
```

The platform works without an API key. Rule-based detection and fixes run offline. The key only enables the LLM explanations and LLM fixes.

## Using the platform

**Web interface** (Streamlit):

```bash
streamlit run ui/streamlit_app.py
```

Pick an example or write a query, optionally add the database error message and the expected rows, then press **Analyze**. Use **Test LLM connection** in the sidebar to check the API key.

**Python:**

```python
from sql_agent.agent import analyze

report = analyze(
    "SELECT c.name, o.total_amount FROM customers c JOIN orders o",
    expected_behavior="Customers with their order totals",
)
print(report.status, report.summary)
for error in report.errors:
    print(error.category, error.description)
```

**Evaluation:**

```bash
python scripts/run_eval.py           # writes data/datasets/metrics.json
```

**Tests:**

```bash
pytest
```

## Configuration

Copy `.env.example` to `.env` and adjust:

| Variable | Purpose | Default |
|---|---|---|
| `GROQ_API_KEY` | Enables LLM explanations and fixes | empty (offline mode) |
| `EXPLAINER_MODEL` | Groq model for explanations | `llama-3.3-70b-versatile` |
| `FIXER_MODEL` | Groq model for SQL corrections | `llama-3.3-70b-versatile` |
| `DB_URL` | Real PostgreSQL database for read-only execution | built-in SQLite demo |
| `AGENT_PUBLISH_EVENTS` | `1` sends every analysis and approval to Kafka (`sql_queries`), so the pipeline sees real results | `0` (off) |
| `AGENT_USER_ID` | User id written in those events by the Streamlit app | `streamlit_user` |
| `CODEBERT_MIN_CONFIDENCE` | Minimum CodeBERT confidence; below it the regex fallback is used | `0.9` |
| `SILVER_SALT` | Secret for hashing user ids in Silver (required by the Silver job) | none |

Restart the app after changing `.env`.

## Project structure

```
.
├── src/sql_agent/          core package
│   ├── agent.py            LangGraph agent (analysis, correction, verification)
│   ├── generation/         error generation and dataset building          (team: sandbox)
│   ├── sandbox/            safe read-only database access                 (team: sandbox)
│   ├── rules/              rule engine and verifier                       (team: sandbox)
│   ├── events/             Kafka producer, consumers, DLQ, retries        (team: kafka)
│   ├── pipeline/           Spark jobs: bronze, silver, gold, sessions,
│   │                       mining                                         (team: lakehouse)
│   ├── ml/                 features, training, evaluation                 (team: ML)
│   ├── llm/                explainer and ready-made templates             (team: serving)
│   ├── api/                FastAPI application                            (team: serving)
│   └── evaluation/         labelled data and accuracy measurement
├── ui/                     Streamlit interface
├── scripts/                evaluation runner, database initialization
├── tests/                  unit, integration, and regression tests
├── infra/                  Kafka topics, MinIO buckets
├── schemas/                event contract (JSON Schema)
├── sql/gold/               star schema for analytics
├── airflow/dags/           pipeline orchestration
├── monitoring/             Prometheus config, Grafana dashboards
├── models/                 trained classifier and metadata
├── notebooks/              step-by-step learning notebooks
├── docs/                   architecture, decisions, reports, team guides
└── data/                   generated data (not tracked in Git)
```

## Data pipeline (Medallion)

Every analysis produces an event. The pipeline turns raw events into analytics-ready data in three layers:

| Layer | Contents | Built by |
|---|---|---|
| **Bronze** | Raw events exactly as received, with ingestion timestamps | Spark Structured Streaming from Kafka |
| **Silver** | Cleaned, deduplicated (MERGE on `event_id`, so re-runs change nothing), privacy-safe (literals masked, user IDs hashed), with query fingerprints | Spark batch jobs |
| **Gold** | Star schema: one fact row per query, with date, user, and error-category dimensions. Aggregates: error rate, most common errors, trends, correction success | Spark, loaded into PostgreSQL |

Records that fail quality checks are moved to a **quarantine** bucket with the reason, not dropped silently. Malformed events go to a **dead letter queue**. The event contract is in `schemas/query_event.schema.json`.

Between Silver and Gold, the **sessions and mining** job (member 5) groups each user's queries into sessions (30 minutes of inactivity ends a session) and pairs every failed query with the similar query that fixed it (same fingerprint, or Levenshtein similarity of at least 0.6). On 20,000 simulated events it found the right fix with 98.6% precision and 99.9% recall ([report](docs/reports/mining_manual_check.md)).

**Run the whole pipeline on a laptop** (no Kafka or MinIO, Java 17+ needed):

```bash
pip install -e ".[bronze,baseline]"
python scripts/run_local_pipeline.py --events 20000 --pg-dsn postgresql://sqlagent:sqlagent@localhost:5432/sqlagent
```

It runs the real code of every layer, loads Gold into PostgreSQL and reconciles it. With Docker, the jobs run one after another: `python -m sql_agent.pipeline.silver.clean_job`, `python -m sql_agent.pipeline.mining`, `python -m sql_agent.pipeline.gold.aggregations` (Airflow DAGs in `airflow/dags/`).

### Gold and dashboards (member 6)

- `sql/gold/star_schema.sql`: `fact_query_events` with `dim_date`, `dim_user`, `dim_error_category`, plus views for the metrics: `gold_daily_summary`, `gold_error_categories`, `gold_error_trend`, `gold_correction_success`, `gold_feedback_quality`, `gold_user_summary`.
- The load is idempotent: Spark writes a staging table, then one transaction upserts into the star schema and removes rows that are no longer in Silver. Reconciliation compares daily totals with Silver and fails the job on any difference. `backfill.py --start --end` rebuilds a date range.
- Grafana (http://localhost:3000): **Business** (totals, error rate, most common errors, trends, correction success, approval rate) and **My mistakes** (one user's errors, trend and recent failed queries). Panels are generated by `scripts/build_dashboards.py`; `--check DSN` runs every panel query on PostgreSQL.
- Performance: [docs/reports/gold_performance.md](docs/reports/gold_performance.md).

### API (member 6)

```bash
pip install -e ".[api]"
uvicorn sql_agent.api.main:app --port 8000        # or: docker compose up -d api
curl -X POST localhost:8000/analyze -H "Content-Type: application/json" \
     -d '{"sql": "SELECT nme FROM customers", "user_id": "user_42"}'
curl -X POST localhost:8000/approve -H "Content-Type: application/json" -d '{"request_id": "<from the answer>"}'
```

Interactive docs at http://localhost:8000/docs, Prometheus metrics at `/metrics`.

### MinIO & Bronze Layer (Member 3)

- **MinIO Object Storage (S3-compatible):** Runs in Docker (`cgr.dev/chainguard/minio`) on port `9000` (S3 API) and `9001` (Web Console), initialized with four buckets: `bronze`, `silver`, `gold`, and `quarantine`.
- **Spark Structured Streaming (`spark-bronze`):** Reads validated events from Kafka (`valid_events`, `startingOffsets=earliest`, `includeHeaders=true` for `src_ts` latency tracking) and writes raw Delta Lake tables to `s3a://bronze/events` (partitioned by `ingest_date`) with checkpointing at `s3a://bronze/_checkpoints/valid_events`.
- **Quality, Historical Load & Maintenance:** Invalid rows are routed to `s3a://quarantine/bronze_events` (`quality.py`); batch historical ingestion uses `historical_loader.py`; Delta compaction/cleanup (`OPTIMIZE` & `VACUUM`) runs via `maintenance.py`; and Prometheus metrics are exposed on `:8002/metrics`.

## Safety

- **Read-only execution.** Only `SELECT` statements run, in a read-only session with a timeout.
- **Destructive statements are rejected** before any analysis (DROP, DELETE, UPDATE, INSERT, ALTER, TRUNCATE, GRANT, CREATE).
- **No data leaves the database for the LLM.** The model receives the schema, the SQL text, error messages, and the expected behavior. It never receives rows.
- **Human approval.** A correction is never applied without an explicit approval click.
- **Audit trail.** Every analysis is written to a log with string and number literals masked.
- **Secrets stay local.** API keys live in `.env`, which Git ignores.

## Testing

| Suite | What it checks | Command |
|---|---|---|
| Regression | The agent's status and categories, false-positive cases (subqueries, CTEs, USING, window functions, GROUP BY alias), and the fix paths | `pytest` |
| API | `/analyze`, `/approve`, validation, metrics | `pytest tests/test_api.py` |
| ML baseline | Features, database split, training | `pytest tests/test_ml_baseline.py` |
| Spark + Gold | Silver rules, sessions, mining, fact rows, idempotent PostgreSQL load, backfill, reconciliation | `GOLD_TEST_PG_DSN=... pytest tests/unit/test_silver_transform.py tests/unit/test_sessions_mining.py tests/unit/test_gold.py` |
| Evaluation | Recall per category and false positives on labelled data | `python scripts/run_eval.py` |
| CI | Every push and pull request runs compilation and the tests | GitHub Actions |
| Integration | No message is lost when a consumer stops and restarts | `tests/integration/` |
| Silver idempotency | Silver job run twice gives identical results (needs Docker) | `python tests/integration/check_silver_idempotency.py` |

## Project status

| Phase | Scope | Status |
|---|---|---|
| 1 | Architecture and planning | Done |
| 2 | Core agent: parser, schema inspector, validator, graph | Done |
| 3 | Detection, correction, verification, retry, clarification | Done |
| 4 | FastAPI backend | Done |
| 5 | Kafka, MinIO, Delta Lake, Spark (Bronze, Silver, sessions, mining, Gold), Airflow DAGs | Done (Airflow is not in docker-compose yet) |
| 6 | Streamlit interface and Grafana dashboards | Done |
| 7 | Evaluation: synthetic data, rule false positives on 3,224 valid Spider queries (0), mining precision, ML baseline | In progress: security tests, real user data |

The team guides in [`docs/team/`](docs/team/) describe each part, its files, and its definition of done.

## Limitations

- **SQLite is looser than PostgreSQL.** It accepts many type mismatches and bare columns in GROUP BY, so data type errors are only fully testable against PostgreSQL (set `DB_URL`).
- **Constraint violations** appear only with write statements, which the platform never executes. They are detected from a database message the user provides.
- **Logical errors** are detected only with expected rows, or with an empty-result heuristic. A query that returns plausible but wrong rows needs a reference to catch.
- **The evaluation set is synthetic.** It shows the detector works on known error patterns. It does not yet measure performance on real user queries.
- **Confidence is evidence-based, not a probability.** It tells you which checks passed, not how likely the fix is to match your intent.

## Team

| Member | Responsibility |
|---|---|
| 1 | Data sources, error generation, sandbox, rule engine |
| 2 | Kafka, Docker Compose, CI, event contract, DLQ |
| 3 | Data lake and Bronze layer (Spark, Delta Lake, MinIO) |
| 4 | Silver layer: cleaning, deduplication, privacy, fingerprints |
| 5 | Sessions, error-to-fix mining, ML classifier |
| 6 | Gold layer, PostgreSQL serving, API, LLM module, dashboards |

## Contributing

1. Pull the latest `main`.
2. Create a branch named after your part, for example `feature/silver`.
3. Commit small, focused changes.
4. Open a pull request into `main`. One teammate reviews before merge.

Shared files (`pyproject.toml`, `requirements.txt`, `docker-compose.yml`, `schemas/`) are owned by member 2. Read [`CONTRIBUTING.md`](CONTRIBUTING.md) for the full rules.

---

*Built as a graduation project. Supervisor: [Placeholder]. University: [Placeholder].*
