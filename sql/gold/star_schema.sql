-- Gold layer: star schema for analytics. Owner: member 6.
-- One fact row per analyzed query; dimensions describe date, user, and error category.
-- Safe to run many times: load_postgres.py runs it before every load.

CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INT PRIMARY KEY,            -- e.g. 20261128
    full_date    DATE NOT NULL,
    year         SMALLINT NOT NULL,
    month        SMALLINT NOT NULL,
    day          SMALLINT NOT NULL,
    day_of_week  SMALLINT NOT NULL           -- 1 = Monday ... 7 = Sunday (ISO)
);

CREATE TABLE IF NOT EXISTS dim_user (
    user_key     BIGSERIAL PRIMARY KEY,
    user_hash    VARCHAR(64) UNIQUE NOT NULL, -- hashed in Silver, never the raw id
    first_seen   TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_error_category (
    category_key      SMALLSERIAL PRIMARY KEY,
    category_code     VARCHAR(40) UNIQUE NOT NULL,  -- e.g. GROUP_BY_ERROR
    category_label    VARCHAR(60) NOT NULL,         -- e.g. Aggregation
    severity_default  VARCHAR(10) NOT NULL
);

INSERT INTO dim_error_category (category_code, category_label, severity_default) VALUES
    ('SYNTAX_ERROR', 'Syntax', 'high'),
    ('INVALID_TABLE', 'Table', 'high'),
    ('INVALID_COLUMN', 'Column', 'high'),
    ('JOIN_ERROR', 'JOIN', 'high'),
    ('GROUP_BY_ERROR', 'Aggregation', 'high'),
    ('DATA_TYPE_ERROR', 'Data Type', 'high'),
    ('CONSTRAINT_VIOLATION', 'Constraint', 'high'),
    ('LOGICAL_SUSPECTED', 'Logical', 'medium'),
    ('EXECUTION_ERROR', 'Runtime', 'high')
ON CONFLICT (category_code) DO NOTHING;

CREATE TABLE IF NOT EXISTS fact_query_events (
    event_id           VARCHAR(64) PRIMARY KEY,
    date_key           INT NOT NULL REFERENCES dim_date(date_key),
    user_key           BIGINT NOT NULL REFERENCES dim_user(user_key),
    category_key       SMALLINT REFERENCES dim_error_category(category_key),  -- NULL when no error
    dialect_code       VARCHAR(20) NOT NULL,
    sql_fingerprint    VARCHAR(64),
    has_error          BOOLEAN NOT NULL,
    validation_status  VARCHAR(20),
    execution_ms       INT,
    retry_count        SMALLINT NOT NULL DEFAULT 0,
    event_ts           TIMESTAMP NOT NULL
);

-- Added for the dashboards: session, database, agent result, user fix and feedback.
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS session_key       VARCHAR(32);
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS database_name     VARCHAR(100);
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS event_type        VARCHAR(30);
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS source            VARCHAR(30);
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS analysis_status   VARCHAR(30);
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS approved          BOOLEAN;
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS fixed_in_session  BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS fix_method        VARCHAR(30);
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS seconds_to_fix    INT;
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS is_late           BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS sql_masked        TEXT;
ALTER TABLE fact_query_events ADD COLUMN IF NOT EXISTS loaded_at         TIMESTAMP NOT NULL DEFAULT now();

CREATE INDEX IF NOT EXISTS idx_fact_date ON fact_query_events (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_category ON fact_query_events (category_key);
CREATE INDEX IF NOT EXISTS idx_fact_user ON fact_query_events (user_key);
CREATE INDEX IF NOT EXISTS idx_fact_ts ON fact_query_events (event_ts);

-- Staging table for loads (see load_postgres.py). UNLOGGED: fast, rebuilt on every load.
CREATE UNLOGGED TABLE IF NOT EXISTS stg_fact_query_events (
    event_id          VARCHAR(64),
    date_key          INT,
    full_date         DATE,
    user_hash         VARCHAR(64),
    category_code     VARCHAR(40),
    dialect_code      VARCHAR(20),
    sql_fingerprint   VARCHAR(64),
    has_error         BOOLEAN,
    validation_status VARCHAR(20),
    execution_ms      INT,
    retry_count       SMALLINT,
    event_ts          TIMESTAMP,
    session_key       VARCHAR(32),
    database_name     VARCHAR(100),
    event_type        VARCHAR(30),
    source            VARCHAR(30),
    analysis_status   VARCHAR(30),
    approved          BOOLEAN,
    fixed_in_session  BOOLEAN,
    fix_method        VARCHAR(30),
    seconds_to_fix    INT,
    is_late           BOOLEAN,
    sql_masked        TEXT
);

-- =====================================================================
-- Aggregates as views: always consistent with the fact table.
-- Grafana reads these (monitoring/grafana/dashboards).
-- =====================================================================

-- Total queries, error rate, user fixes and agent results per day.
CREATE OR REPLACE VIEW gold_daily_summary AS
SELECT d.full_date,
       COUNT(*)                                                      AS total_queries,
       COUNT(*) FILTER (WHERE f.has_error)                           AS failed_queries,
       ROUND(AVG(f.has_error::int)::numeric, 4)                      AS error_rate,
       COUNT(*) FILTER (WHERE f.has_error AND f.fixed_in_session)    AS fixed_queries,
       ROUND((COUNT(*) FILTER (WHERE f.has_error AND f.fixed_in_session))::numeric
             / NULLIF(COUNT(*) FILTER (WHERE f.has_error), 0), 4)    AS fix_rate,
       ROUND(AVG(f.seconds_to_fix) FILTER (WHERE f.fixed_in_session), 1) AS avg_seconds_to_fix,
       COUNT(DISTINCT f.user_key)                                    AS active_users,
       COUNT(*) FILTER (WHERE f.is_late)                             AS late_events
FROM fact_query_events f
JOIN dim_date d USING (date_key)
GROUP BY d.full_date;

-- Most common errors.
CREATE OR REPLACE VIEW gold_error_categories AS
SELECT c.category_code,
       c.category_label,
       COUNT(*)                                                      AS failed_queries,
       ROUND(COUNT(*)::numeric / NULLIF(SUM(COUNT(*)) OVER (), 0), 4) AS share,
       ROUND(AVG(f.fixed_in_session::int)::numeric, 4)               AS fix_rate
FROM fact_query_events f
JOIN dim_error_category c USING (category_key)
WHERE f.has_error
GROUP BY c.category_code, c.category_label;

-- Error trend per day and category.
CREATE OR REPLACE VIEW gold_error_trend AS
SELECT d.full_date, c.category_code, COUNT(*) AS failed_queries
FROM fact_query_events f
JOIN dim_date d USING (date_key)
JOIN dim_error_category c USING (category_key)
WHERE f.has_error
GROUP BY d.full_date, c.category_code;

-- Correction success: by the agent (verified fixes) and by users (fixed later in the session).
CREATE OR REPLACE VIEW gold_correction_success AS
SELECT 'agent'::text AS fixed_by,
       COUNT(*) FILTER (WHERE analysis_status IS NOT NULL AND has_error)                AS failed_queries,
       COUNT(*) FILTER (WHERE analysis_status IN ('fixed_verified', 'fixed_unverified')) AS fixed_queries,
       ROUND((COUNT(*) FILTER (WHERE analysis_status = 'fixed_verified'))::numeric
             / NULLIF(COUNT(*) FILTER (WHERE analysis_status IS NOT NULL AND has_error), 0), 4) AS success_rate
FROM fact_query_events
UNION ALL
SELECT 'user',
       COUNT(*) FILTER (WHERE has_error),
       COUNT(*) FILTER (WHERE has_error AND fixed_in_session AND fix_method <> 'agent_correction'),
       ROUND((COUNT(*) FILTER (WHERE has_error AND fixed_in_session AND fix_method <> 'agent_correction'))::numeric
             / NULLIF(COUNT(*) FILTER (WHERE has_error), 0), 4)
FROM fact_query_events;

-- Feedback quality: how many proposed corrections users approved.
CREATE OR REPLACE VIEW gold_feedback_quality AS
SELECT COUNT(*) FILTER (WHERE analysis_status IN ('fixed_verified', 'fixed_unverified')) AS proposed,
       COUNT(*) FILTER (WHERE approved)                                                  AS approved,
       ROUND((COUNT(*) FILTER (WHERE approved))::numeric
             / NULLIF(COUNT(*) FILTER (WHERE analysis_status IN ('fixed_verified', 'fixed_unverified')), 0), 4)
                                                                                         AS approval_rate
FROM fact_query_events;

-- One row per user: for the "My mistakes" dashboard.
CREATE OR REPLACE VIEW gold_user_summary AS
SELECT u.user_hash,
       COUNT(*)                                   AS total_queries,
       COUNT(*) FILTER (WHERE f.has_error)        AS failed_queries,
       ROUND(AVG(f.has_error::int)::numeric, 4)   AS error_rate,
       COUNT(*) FILTER (WHERE f.fixed_in_session) AS fixed_queries,
       MAX(f.event_ts)                            AS last_seen
FROM fact_query_events f
JOIN dim_user u USING (user_key)
GROUP BY u.user_hash;
