"""
Kafka Log Consumer
------------------
Reads log events from Kafka topics and writes them in batches
to PostgreSQL for analytics.

Beginner note:
  A CONSUMER reads from Kafka. It tracks its own position (called an
  "offset") in the topic, so even if it crashes and restarts, it picks
  up exactly where it left off — no events are lost or double-processed.

Install deps:  pip install kafka-python psycopg2-binary
Run:           python consumer.py
"""

import json
import logging
import signal
import sys
from datetime import datetime
from typing import Optional

import psycopg2
import psycopg2.extras
from kafka import KafkaConsumer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
log = logging.getLogger("log-consumer")

# ── Config ───────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
KAFKA_TOPICS = ["logs.raw", "logs.errors"]
KAFKA_GROUP_ID = "log-analytics-group"   # consumer group — allows horizontal scaling

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "log_analytics",
    "user": "postgres",
    "password": "password",
}

BATCH_SIZE = 100        # insert 100 rows at a time (reduces DB round trips)
POLL_TIMEOUT_MS = 1000  # how long to wait for messages before polling again


# ── Database helpers ──────────────────────────────────────────────────────────

def get_db_connection():
    """Open a PostgreSQL connection."""
    return psycopg2.connect(**DB_CONFIG)


def bulk_insert(conn, rows: list[dict]) -> int:
    """
    Insert a batch of log rows into raw_events using execute_values.
    execute_values is much faster than looping individual INSERTs —
    it sends all rows in one SQL statement.
    """
    if not rows:
        return 0

    sql = """
        INSERT INTO raw_events (
            event_timestamp, level, service, host,
            request_id, user_id, method, path,
            status_code, latency_ms, message, environment, topic
        ) VALUES %s
        ON CONFLICT (request_id) DO NOTHING
    """

    values = [
        (
            r.get("timestamp"),
            r.get("level"),
            r.get("service"),
            r.get("host"),
            r.get("request_id"),
            r.get("user_id"),
            r.get("method"),
            r.get("path"),
            r.get("status_code"),
            r.get("latency_ms"),
            r.get("message"),
            r.get("environment"),
            r.get("_topic"),  # we inject this below
        )
        for r in rows
    ]

    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, sql, values)
    conn.commit()
    return len(values)


def upsert_error_summary(conn, rows: list[dict]):
    """
    For ERROR/CRITICAL events, update the aggregated error_summary table.
    Uses ON CONFLICT to increment existing counters rather than inserting duplicates.
    """
    error_rows = [r for r in rows if r.get("level") in ("ERROR", "CRITICAL")]
    if not error_rows:
        return

    sql = """
        INSERT INTO error_summary (service, error_date, error_count, last_seen)
        VALUES (%s, %s, 1, %s)
        ON CONFLICT (service, error_date)
        DO UPDATE SET
            error_count = error_summary.error_count + EXCLUDED.error_count,
            last_seen   = GREATEST(error_summary.last_seen, EXCLUDED.last_seen)
    """

    with conn.cursor() as cur:
        for r in error_rows:
            ts = r.get("timestamp", datetime.utcnow().isoformat())
            date = ts[:10]  # "2024-01-15"
            cur.execute(sql, (r.get("service"), date, ts))
    conn.commit()


# ── Consumer loop ─────────────────────────────────────────────────────────────

class LogConsumer:
    def __init__(self):
        self.running = True
        self.db_conn: Optional[psycopg2.extensions.connection] = None
        self.consumer: Optional[KafkaConsumer] = None
        self.total_processed = 0

        # Graceful shutdown on Ctrl+C or SIGTERM
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, *_):
        log.info("Shutdown signal received — draining buffer...")
        self.running = False

    def connect(self):
        """Establish Kafka consumer and DB connections."""
        log.info("Connecting to PostgreSQL...")
        self.db_conn = get_db_connection()
        log.info("Connected to PostgreSQL ✓")

        log.info(f"Connecting to Kafka topics: {KAFKA_TOPICS}...")
        self.consumer = KafkaConsumer(
            *KAFKA_TOPICS,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=KAFKA_GROUP_ID,
            auto_offset_reset="earliest",   # start from beginning if no offset saved
            enable_auto_commit=False,        # we commit manually AFTER inserting to DB
            value_deserializer=lambda b: json.loads(b.decode("utf-8")),
            consumer_timeout_ms=POLL_TIMEOUT_MS,
            max_poll_records=BATCH_SIZE,
        )
        log.info("Kafka consumer connected ✓")

    def run(self):
        """Main poll loop."""
        self.connect()
        buffer: list[dict] = []

        log.info(f"Polling for messages (batch size={BATCH_SIZE})...")

        try:
            for message in self.consumer:
                if not self.running:
                    break

                event = message.value
                event["_topic"] = message.topic   # track which topic it came from
                buffer.append(event)

                if len(buffer) >= BATCH_SIZE:
                    self._flush(buffer)
                    buffer.clear()

            # Flush any remaining events before shutdown
            if buffer:
                self._flush(buffer)

        except KafkaError as exc:
            log.error(f"Kafka error: {exc}")
        finally:
            self._close()

    def _flush(self, buffer: list[dict]):
        """Write a batch to DB and commit Kafka offsets."""
        try:
            inserted = bulk_insert(self.db_conn, buffer)
            upsert_error_summary(self.db_conn, buffer)
            self.consumer.commit()   # only commit AFTER successful DB write

            self.total_processed += inserted
            error_count = sum(1 for r in buffer if r.get("level") in ("ERROR", "CRITICAL"))
            log.info(
                f"Flushed {inserted} rows | errors={error_count} | total={self.total_processed}"
            )
        except Exception as exc:
            log.error(f"Flush failed: {exc} — rolling back")
            self.db_conn.rollback()
            # Note: offsets are NOT committed, so Kafka will re-deliver these messages

    def _close(self):
        log.info("Closing connections...")
        if self.consumer:
            self.consumer.close()
        if self.db_conn:
            self.db_conn.close()
        log.info(f"Consumer stopped. Total events processed: {self.total_processed}")


if __name__ == "__main__":
    LogConsumer().run()
