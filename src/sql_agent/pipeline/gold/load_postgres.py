"""Loads Gold tables into the PostgreSQL serving database.

Owner: member 6

Steps (load_fact):
1. Run sql/gold/star_schema.sql (CREATE IF NOT EXISTS, views, category seed): safe every time.
2. Spark partitions write the fact rows into the staging table in parallel (psycopg2,
   no JDBC jar needed).
3. One transaction moves staging into the star schema: new dates, upsert users, then
   INSERT ... ON CONFLICT (event_id) DO UPDATE for the facts. Running the load twice gives the
   same tables (idempotent). With replace_dates, facts of those dates that are not in the new
   data are deleted first (backfill).
"""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[4]
STAR_SCHEMA = PROJECT_ROOT / "sql" / "gold" / "star_schema.sql"
BATCH = 2000

STAGE_COLUMNS = [
    "event_id", "date_key", "full_date", "user_hash", "category_code", "dialect_code",
    "sql_fingerprint", "has_error", "validation_status", "execution_ms", "retry_count",
    "event_ts", "session_key", "database_name", "event_type", "source", "analysis_status",
    "approved", "fixed_in_session", "fix_method", "seconds_to_fix", "is_late", "sql_masked",
]

MERGE_SQL = """
INSERT INTO dim_date (date_key, full_date, year, month, day, day_of_week)
SELECT DISTINCT date_key, full_date, EXTRACT(YEAR FROM full_date), EXTRACT(MONTH FROM full_date),
       EXTRACT(DAY FROM full_date), EXTRACT(ISODOW FROM full_date)
FROM stg_fact_query_events
ON CONFLICT (date_key) DO NOTHING;

INSERT INTO dim_user (user_hash, first_seen)
SELECT user_hash, MIN(event_ts) FROM stg_fact_query_events GROUP BY user_hash
ON CONFLICT (user_hash) DO UPDATE SET first_seen = LEAST(dim_user.first_seen, EXCLUDED.first_seen);

INSERT INTO fact_query_events (
    event_id, date_key, user_key, category_key, dialect_code, sql_fingerprint, has_error,
    validation_status, execution_ms, retry_count, event_ts, session_key, database_name, event_type,
    source, analysis_status, approved, fixed_in_session, fix_method, seconds_to_fix, is_late,
    sql_masked, loaded_at)
SELECT DISTINCT ON (s.event_id)
       s.event_id, s.date_key, u.user_key, c.category_key, s.dialect_code, s.sql_fingerprint,
       s.has_error, s.validation_status, s.execution_ms, COALESCE(s.retry_count, 0), s.event_ts,
       s.session_key, s.database_name, s.event_type, s.source, s.analysis_status, s.approved,
       COALESCE(s.fixed_in_session, FALSE), s.fix_method, s.seconds_to_fix, COALESCE(s.is_late, FALSE),
       s.sql_masked, now()
FROM stg_fact_query_events s
JOIN dim_user u ON u.user_hash = s.user_hash
LEFT JOIN dim_error_category c ON c.category_code = s.category_code
ORDER BY s.event_id
ON CONFLICT (event_id) DO UPDATE SET
    date_key = EXCLUDED.date_key, user_key = EXCLUDED.user_key, category_key = EXCLUDED.category_key,
    dialect_code = EXCLUDED.dialect_code, sql_fingerprint = EXCLUDED.sql_fingerprint,
    has_error = EXCLUDED.has_error, validation_status = EXCLUDED.validation_status,
    execution_ms = EXCLUDED.execution_ms, retry_count = EXCLUDED.retry_count,
    event_ts = EXCLUDED.event_ts, session_key = EXCLUDED.session_key,
    database_name = EXCLUDED.database_name, event_type = EXCLUDED.event_type,
    source = EXCLUDED.source, analysis_status = EXCLUDED.analysis_status,
    approved = EXCLUDED.approved, fixed_in_session = EXCLUDED.fixed_in_session,
    fix_method = EXCLUDED.fix_method, seconds_to_fix = EXCLUDED.seconds_to_fix,
    is_late = EXCLUDED.is_late, sql_masked = EXCLUDED.sql_masked, loaded_at = now();
"""


def connect(dsn):
    import psycopg2

    return psycopg2.connect(dsn)


def ensure_schema(dsn):
    with connect(dsn) as conn, conn.cursor() as cur:
        # One lock so two loads cannot run the DDL at the same time.
        cur.execute("SELECT pg_advisory_xact_lock(424242)")
        cur.execute(STAR_SCHEMA.read_text(encoding="utf-8"))


def _write_partition(dsn):
    def write(rows):
        from psycopg2.extras import execute_values

        conn = connect(dsn)
        try:
            with conn, conn.cursor() as cur:
                batch = []
                for row in rows:
                    batch.append(tuple(row[c] for c in STAGE_COLUMNS))
                    if len(batch) >= BATCH:
                        execute_values(cur, INSERT_STAGE, batch, page_size=BATCH)
                        batch = []
                if batch:
                    execute_values(cur, INSERT_STAGE, batch, page_size=BATCH)
        finally:
            conn.close()
    return write


INSERT_STAGE = f"INSERT INTO stg_fact_query_events ({', '.join(STAGE_COLUMNS)}) VALUES %s"


def load_fact(fact_df, dsn, replace_dates=None):
    """Loads a fact DataFrame (aggregations.build_fact) into PostgreSQL.

    replace_dates: (first_date, last_date) to replace those days completely (backfill).
    Returns a dict with row counts.
    """
    ensure_schema(dsn)
    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("TRUNCATE stg_fact_query_events")

    fact_df.select(*STAGE_COLUMNS).foreachPartition(_write_partition(dsn))

    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(424243)")
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT event_id) FROM stg_fact_query_events")
        staged, distinct = cur.fetchone()
        deleted = 0
        if replace_dates:
            cur.execute(
                "DELETE FROM fact_query_events f WHERE f.date_key BETWEEN %s AND %s "
                "AND NOT EXISTS (SELECT 1 FROM stg_fact_query_events s WHERE s.event_id = f.event_id)",
                (int(replace_dates[0].strftime("%Y%m%d")), int(replace_dates[1].strftime("%Y%m%d"))),
            )
            deleted = cur.rowcount
        cur.execute(MERGE_SQL)
        cur.execute("TRUNCATE stg_fact_query_events")
        cur.execute("SELECT COUNT(*) FROM fact_query_events")
        total = cur.fetchone()[0]
    return {"staged": staged, "distinct_events": distinct, "deleted": deleted, "fact_rows_total": total}
