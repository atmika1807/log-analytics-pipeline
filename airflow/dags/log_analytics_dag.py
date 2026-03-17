"""
Airflow DAG — Log Analytics ETL Pipeline
-----------------------------------------
This DAG orchestrates the ETL (Extract → Transform → Validate → Load) pipeline.
It runs every 5 minutes, pulling batches from Kafka and writing to PostgreSQL.

Beginner note on Airflow:
  A DAG (Directed Acyclic Graph) is a workflow definition. It describes WHAT
  to run and in WHAT ORDER — but Airflow handles the scheduling, retries,
  and monitoring for you.

  Key concepts used here:
    Task         — one unit of work (a Python function decorated with @task)
    TaskInstance — one execution of a task at a specific time
    XCom         — cross-task communication; lets tasks pass data to each other
    Retries      — if a task fails, Airflow waits and tries again automatically

  FAULT ISOLATION (the key design choice):
    Because each stage is a separate task, a failure in "validate" does NOT
    re-run "ingest". Airflow marks only the failed task red — you fix and
    re-run from that checkpoint. Without this, a bug at step 3 would waste
    all the work done in steps 1 and 2.

Install:  pip install apache-airflow apache-airflow-providers-postgres
Airflow UI: http://localhost:8080  (admin/admin by default)
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

# ── DAG-level defaults ────────────────────────────────────────────────────────
# These apply to every task unless overridden on the task itself.
DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,       # don't block if previous run failed
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,  # wait 2m, 4m, 8m between retries
    "email_on_failure": False,          # set to True + configure SMTP for alerts
}

BATCH_SIZE = 5_000      # rows to process per DAG run
KAFKA_TOPIC = "logs.raw"
POSTGRES_CONN_ID = "log_analytics_postgres"    # set this up in Airflow's Connections UI


# =============================================================================
# DAG definition
# =============================================================================
@dag(
    dag_id="log_analytics_etl",
    description="Ingest Kafka log events → transform → validate → load to PostgreSQL",
    schedule="*/5 * * * *",     # every 5 minutes (cron syntax)
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,              # don't backfill missed runs on startup
    max_active_runs=1,          # only one run at a time (prevents race conditions)
    tags=["logs", "kafka", "etl"],
    default_args=DEFAULT_ARGS,
)
def log_analytics_pipeline():
    """
    ETL pipeline DAG.

    Task execution order (set by dependencies at the bottom of this function):
        ingest → transform → validate → load → record_run

    If any task fails:
      - Airflow retries it with exponential backoff
      - Downstream tasks are blocked until it succeeds
      - Upstream tasks are NOT re-run (fault isolation)
    """

    # ── Task 1: Ingest ────────────────────────────────────────────────────────
    @task(task_id="ingest_from_kafka")
    def ingest(**context) -> list[dict]:
        """
        Pull a batch of messages from Kafka.

        In production this would use confluent-kafka or kafka-python.
        Here we simulate a batch for clarity, but the structure is identical.

        XCom: returns the raw batch; Airflow stores it so the next task can read it.
        Note: for very large batches, write to a temp file and return the path instead
              of returning raw data (XCom has a ~48KB limit by default).
        """
        log.info(f"Ingesting up to {BATCH_SIZE} events from Kafka topic '{KAFKA_TOPIC}'")

        # ── In production: replace this block ──────────────────────────────
        # from kafka import KafkaConsumer
        # consumer = KafkaConsumer(KAFKA_TOPIC, bootstrap_servers=["localhost:9092"],
        #                          auto_offset_reset="earliest", enable_auto_commit=False,
        #                          consumer_timeout_ms=5000, max_poll_records=BATCH_SIZE)
        # raw_batch = [msg.value for msg in consumer]
        # consumer.commit()
        # consumer.close()
        # ── End production block ────────────────────────────────────────────

        # Simulated batch for this example
        raw_batch = _simulate_kafka_batch(BATCH_SIZE)

        log.info(f"Ingested {len(raw_batch)} raw events")
        return raw_batch   # passed to the next task via XCom

    # ── Task 2: Transform ─────────────────────────────────────────────────────
    @task(task_id="transform_logs")
    def transform(raw_batch: list[dict]) -> list[dict]:
        """
        Clean and enrich raw log events.

        Transformations applied:
          • Normalise timestamp to UTC ISO-8601
          • Upper-case log levels (in case producers send mixed case)
          • Truncate excessively long message strings
          • Derive latency_bucket for efficient GROUP BY queries
          • Add ingestion metadata
        """
        log.info(f"Transforming {len(raw_batch)} events")
        transformed = []

        for event in raw_batch:
            try:
                cleaned = _transform_single(event)
                transformed.append(cleaned)
            except Exception as exc:
                # Log and skip bad events rather than crashing the whole task
                log.warning(f"Skipping malformed event {event.get('request_id')}: {exc}")

        log.info(f"Transform complete: {len(transformed)} valid / {len(raw_batch) - len(transformed)} skipped")
        return transformed

    # ── Task 3: Validate ──────────────────────────────────────────────────────
    @task(task_id="validate_schema")
    def validate(transformed: list[dict]) -> list[dict]:
        """
        Assert data quality before writing to the database.

        This is the safety net: if > 5% of events are malformed,
        the task FAILS and the load task never runs.
        Airflow will alert and retry rather than polluting the DB.
        """
        log.info(f"Validating {len(transformed)} events")

        required_fields = {"timestamp", "level", "service", "request_id"}
        valid_levels = {"INFO", "DEBUG", "WARNING", "ERROR", "CRITICAL"}

        valid, invalid = [], []

        for event in transformed:
            issues = []
            if not required_fields.issubset(event.keys()):
                issues.append(f"missing fields: {required_fields - event.keys()}")
            if event.get("level") not in valid_levels:
                issues.append(f"unknown level '{event.get('level')}'")
            if not isinstance(event.get("latency_ms"), (int, float)):
                issues.append("latency_ms must be numeric")

            if issues:
                log.debug(f"Invalid event {event.get('request_id')}: {issues}")
                invalid.append(event)
            else:
                valid.append(event)

        error_rate = len(invalid) / max(len(transformed), 1)
        log.info(f"Validation: {len(valid)} valid, {len(invalid)} invalid ({error_rate:.1%} error rate)")

        if error_rate > 0.05:   # 5% threshold
            raise ValueError(
                f"Data quality check FAILED: {error_rate:.1%} invalid events exceed 5% threshold. "
                "Aborting load to prevent corrupting the database."
            )

        return valid

    # ── Task 4: Load ──────────────────────────────────────────────────────────
    @task(task_id="bulk_load_postgres")
    def load(valid_events: list[dict]) -> int:
        """
        Bulk insert validated events into PostgreSQL.

        Uses psycopg2's execute_values for batch inserts — dramatically
        faster than row-by-row INSERT statements.
        """
        if not valid_events:
            log.info("No events to load")
            return 0

        log.info(f"Loading {len(valid_events)} events into PostgreSQL")

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = hook.get_conn()

        rows = [
            (
                e["timestamp"], e["level"], e["service"], e.get("host"),
                e["request_id"], e.get("user_id"), e.get("method"), e.get("path"),
                e.get("status_code"), e.get("latency_ms"), e.get("message"),
                e.get("environment", "production"),
            )
            for e in valid_events
        ]

        sql = """
            INSERT INTO raw_events (
                event_timestamp, level, service, host,
                request_id, user_id, method, path,
                status_code, latency_ms, message, environment
            ) VALUES %s
            ON CONFLICT (request_id) DO NOTHING
        """

        import psycopg2.extras
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, sql, rows, page_size=500)
        conn.commit()
        conn.close()

        log.info(f"Successfully loaded {len(rows)} rows")
        return len(rows)

    # ── Task 5: Record run ────────────────────────────────────────────────────
    @task(task_id="record_pipeline_run")
    def record_run(rows_loaded: int, **context):
        """
        Write a summary of this DAG run to the pipeline_runs audit table.
        Useful for monitoring pipeline health over time.
        """
        run_id = context["run_id"]
        start = context["data_interval_start"]

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        hook.run(
            """
            INSERT INTO pipeline_runs (dag_id, run_id, start_time, end_time, status, rows_ingested)
            VALUES (%s, %s, %s, NOW(), 'success', %s)
            ON CONFLICT (run_id) DO UPDATE SET
                end_time = NOW(), status = 'success', rows_ingested = EXCLUDED.rows_ingested
            """,
            parameters=("log_analytics_etl", run_id, start, rows_loaded),
        )
        log.info(f"Recorded run {run_id}: {rows_loaded} rows ingested")

    # ── Wire up the DAG (defines execution order) ─────────────────────────────
    raw       = ingest()
    cleaned   = transform(raw)
    validated = validate(cleaned)
    loaded    = load(validated)
    record_run(loaded)


# =============================================================================
# Helpers (pure functions — easy to unit test independently)
# =============================================================================

def _transform_single(event: dict) -> dict:
    """Apply all transformations to a single log event."""
    import uuid
    from datetime import datetime

    # Normalise timestamp
    ts_raw = event.get("timestamp", "")
    try:
        ts = datetime.fromisoformat(ts_raw.replace("Z", "+00:00")).isoformat()
    except (ValueError, AttributeError):
        ts = datetime.now(timezone.utc).isoformat()

    # Latency bucket (aids GROUP BY performance vs numeric range queries)
    latency = event.get("latency_ms", 0) or 0
    if latency < 100:
        bucket = "fast"
    elif latency < 500:
        bucket = "normal"
    elif latency < 2000:
        bucket = "slow"
    else:
        bucket = "very_slow"

    return {
        "timestamp":      ts,
        "level":          (event.get("level") or "INFO").upper().strip(),
        "service":        (event.get("service") or "unknown").lower().strip(),
        "host":           event.get("host"),
        "request_id":     str(event.get("request_id") or uuid.uuid4()),
        "user_id":        event.get("user_id"),
        "method":         (event.get("method") or "").upper() or None,
        "path":           (event.get("path") or "")[:255] or None,
        "status_code":    int(event.get("status_code") or 0) or None,
        "latency_ms":     int(latency),
        "latency_bucket": bucket,
        "message":        (event.get("message") or "")[:500],
        "environment":    event.get("environment", "production"),
    }


def _simulate_kafka_batch(n: int) -> list[dict]:
    """Generate n fake log events (used in place of real Kafka in this demo)."""
    import random, uuid
    from datetime import datetime
    levels = ["INFO"] * 7 + ["WARNING", "ERROR", "CRITICAL"]
    services = ["auth-service", "payment-service", "user-api", "search-service"]
    paths = ["/api/users", "/api/orders", "/api/search", "/api/auth/login"]
    return [
        {
            "timestamp":   datetime.now(timezone.utc).isoformat(),
            "level":       random.choice(levels),
            "service":     random.choice(services),
            "host":        f"host-{random.randint(1,20)}.internal",
            "request_id":  str(uuid.uuid4()),
            "user_id":     str(uuid.uuid4()) if random.random() > 0.3 else None,
            "method":      random.choice(["GET", "POST", "PUT", "DELETE"]),
            "path":        random.choice(paths),
            "status_code": random.choice([200, 201, 400, 401, 404, 500, 503]),
            "latency_ms":  random.randint(5, 5000),
            "message":     "Simulated log event",
            "environment": "production",
        }
        for _ in range(n)
    ]


# Instantiate the DAG
log_analytics_pipeline()
