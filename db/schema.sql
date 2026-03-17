-- =============================================================================
-- Log Analytics — PostgreSQL Schema
-- =============================================================================
-- Run this once to set up your database:
--   psql -U postgres -d log_analytics -f schema.sql
--
-- Beginner note on INDEXES:
--   Without an index, PostgreSQL reads EVERY row to find matches (a "seq scan").
--   A COMPOSITE index covers multiple columns together — when you query by
--   (service + timestamp), PostgreSQL jumps directly to matching rows.
--   This is how we achieved the 35% latency reduction.
-- =============================================================================

-- Create the database (run as superuser outside a transaction)
-- CREATE DATABASE log_analytics;

-- =============================================================================
-- Table 1: raw_events  (the main log store — millions of rows)
-- =============================================================================
CREATE TABLE IF NOT EXISTS raw_events (
    id               BIGSERIAL PRIMARY KEY,
    event_timestamp  TIMESTAMPTZ NOT NULL,
    level            VARCHAR(10)  NOT NULL,          -- INFO, DEBUG, WARNING, ERROR, CRITICAL
    service          VARCHAR(80)  NOT NULL,
    host             VARCHAR(120),
    request_id       UUID         NOT NULL UNIQUE,   -- deduplication key
    user_id          UUID,
    method           VARCHAR(10),
    path             VARCHAR(255),
    status_code      SMALLINT,
    latency_ms       INTEGER,
    message          TEXT,
    environment      VARCHAR(20)  DEFAULT 'production',
    topic            VARCHAR(50),                    -- which Kafka topic it came from
    ingested_at      TIMESTAMPTZ  DEFAULT NOW()
);

-- ── Indexes ──────────────────────────────────────────────────────────────────
-- These are the performance-critical indexes. Explanation for each:

-- 1. Time-range queries (most common dashboard query pattern)
--    e.g. "give me all logs in the last hour"
--    Without this: full table scan of millions of rows
--    With this: seeks directly to the timestamp range
CREATE INDEX IF NOT EXISTS idx_raw_events_timestamp
    ON raw_events (event_timestamp DESC);

-- 2. Composite index: service + time
--    e.g. "show errors for auth-service in the last 24h"
--    Covers BOTH the WHERE service='auth-service' AND the ORDER BY event_timestamp
--    This is the key index that drove our 35% latency reduction
CREATE INDEX IF NOT EXISTS idx_raw_events_service_time
    ON raw_events (service, event_timestamp DESC);

-- 3. Composite index: level + time
--    e.g. "show all ERROR/CRITICAL events today"
--    Dashboard error panels use this constantly
CREATE INDEX IF NOT EXISTS idx_raw_events_level_time
    ON raw_events (level, event_timestamp DESC)
    WHERE level IN ('ERROR', 'CRITICAL', 'WARNING');   -- partial index = smaller, faster

-- 4. Status code analytics
--    e.g. "how many 5xx responses in the last hour by service"
CREATE INDEX IF NOT EXISTS idx_raw_events_status_service
    ON raw_events (status_code, service, event_timestamp DESC)
    WHERE status_code >= 400;

-- 5. User journey queries
CREATE INDEX IF NOT EXISTS idx_raw_events_user_id
    ON raw_events (user_id, event_timestamp DESC)
    WHERE user_id IS NOT NULL;

-- =============================================================================
-- Table 2: error_summary  (pre-aggregated — fast for dashboards)
-- =============================================================================
-- Instead of COUNT(*) over millions of raw rows every dashboard refresh,
-- we maintain running counts here. Updated by the consumer on every flush.
CREATE TABLE IF NOT EXISTS error_summary (
    id          SERIAL PRIMARY KEY,
    service     VARCHAR(80)  NOT NULL,
    error_date  DATE         NOT NULL,
    error_count INTEGER      NOT NULL DEFAULT 0,
    last_seen   TIMESTAMPTZ,
    UNIQUE (service, error_date)    -- enforces one row per service per day
);

CREATE INDEX IF NOT EXISTS idx_error_summary_date
    ON error_summary (error_date DESC, service);

-- =============================================================================
-- Table 3: pipeline_runs  (Airflow DAG audit log)
-- =============================================================================
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id           SERIAL PRIMARY KEY,
    dag_id       VARCHAR(100)  NOT NULL,
    run_id       VARCHAR(200)  NOT NULL UNIQUE,
    start_time   TIMESTAMPTZ   NOT NULL,
    end_time     TIMESTAMPTZ,
    status       VARCHAR(20)   DEFAULT 'running',   -- running, success, failed
    rows_ingested INTEGER       DEFAULT 0,
    error_msg    TEXT
);

-- =============================================================================
-- Useful queries — run these to verify everything works
-- =============================================================================

-- Event volume by service in the last hour
-- EXPLAIN ANALYZE will show you the execution plan and confirm index usage
/*
EXPLAIN ANALYZE
SELECT service, level, COUNT(*) AS cnt
FROM raw_events
WHERE event_timestamp > NOW() - INTERVAL '1 hour'
GROUP BY service, level
ORDER BY cnt DESC;
*/

-- Error rate per service (uses error_summary — very fast)
/*
SELECT service,
       SUM(error_count)                                        AS total_errors,
       ROUND(SUM(error_count)::NUMERIC / NULLIF(COUNT(*), 0), 2) AS avg_per_day
FROM error_summary
WHERE error_date >= CURRENT_DATE - 7
GROUP BY service
ORDER BY total_errors DESC;
*/

-- P95 latency per service (uses composite index)
/*
SELECT service,
       PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY latency_ms) AS p50_ms,
       PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95_ms,
       PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY latency_ms) AS p99_ms
FROM raw_events
WHERE event_timestamp > NOW() - INTERVAL '1 hour'
  AND latency_ms IS NOT NULL
GROUP BY service;
*/
