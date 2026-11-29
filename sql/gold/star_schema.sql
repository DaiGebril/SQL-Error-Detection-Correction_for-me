-- Gold layer: star schema for analytics. Owner: member 6.
-- One fact row per analyzed query; dimensions describe date, user, and error category.

CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INT PRIMARY KEY,            -- e.g. 20261128
    full_date    DATE NOT NULL,
    year         SMALLINT NOT NULL,
    month        SMALLINT NOT NULL,
    day          SMALLINT NOT NULL,
    day_of_week  SMALLINT NOT NULL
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

CREATE INDEX IF NOT EXISTS idx_fact_date ON fact_query_events (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_category ON fact_query_events (category_key);
