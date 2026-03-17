"""
Kafka Log Producer
------------------
Simulates multiple services (app, server, db) generating log events
and publishing them to a Kafka topic.

Beginner note:
  A Kafka PRODUCER is like a writer. It creates messages and drops
  them into a named "topic" (think of a topic as a labelled queue).
  Multiple consumers can then read from that same topic independently.

Install deps:  pip install kafka-python faker
Run:           python producer.py
"""

import json
import time
import random
from datetime import datetime, timezone
from kafka import KafkaProducer
from faker import Faker

fake = Faker()

# ── Config ──────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC_RAW_LOGS = "logs.raw"
TOPIC_ERRORS = "logs.errors"
EVENTS_PER_SECOND = 10  # how fast to produce events

# ── Log level weights (errors are rare, as in real life) ────────────────────
LOG_LEVELS = ["INFO", "INFO", "INFO", "INFO", "DEBUG", "WARNING", "ERROR", "CRITICAL"]
SERVICES = ["auth-service", "payment-service", "user-api", "search-service", "mailer"]
HTTP_METHODS = ["GET", "POST", "PUT", "DELETE"]
HTTP_PATHS = ["/api/users", "/api/orders", "/api/search", "/api/auth/login", "/api/products"]
HTTP_STATUS_CODES = [200, 200, 200, 201, 204, 400, 401, 403, 404, 500, 503]


def make_log_event() -> dict:
    """
    Build a realistic log event dictionary.
    This is what each message in Kafka will look like.
    """
    level = random.choice(LOG_LEVELS)
    service = random.choice(SERVICES)
    status = random.choice(HTTP_STATUS_CODES)

    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "service": service,
        "host": fake.hostname(),
        "request_id": fake.uuid4(),
        "user_id": fake.uuid4() if random.random() > 0.2 else None,
        "method": random.choice(HTTP_METHODS),
        "path": random.choice(HTTP_PATHS),
        "status_code": status,
        "latency_ms": random.randint(5, 2000) if level != "ERROR" else random.randint(2000, 15000),
        "message": _make_message(level, service, status),
        "environment": random.choice(["production", "staging"]),
    }


def _make_message(level: str, service: str, status: int) -> str:
    if level in ("ERROR", "CRITICAL"):
        return random.choice([
            f"Unhandled exception in {service}: NullPointerException",
            f"Database connection timeout after 30s in {service}",
            f"HTTP {status} – downstream dependency unavailable",
            f"Memory limit exceeded in worker process",
        ])
    elif level == "WARNING":
        return f"Slow response detected ({status}) — latency above threshold"
    return f"Request processed successfully with status {status}"


def on_send_success(record_metadata):
    """Called by Kafka when a message is confirmed stored."""
    print(
        f"  ✓ [{record_metadata.topic}] "
        f"partition={record_metadata.partition} "
        f"offset={record_metadata.offset}"
    )


def on_send_error(exc):
    print(f"  ✗ Failed to send: {exc}")


def run():
    """
    Main loop — creates a KafkaProducer and continuously sends log events.

    KafkaProducer config explained:
      bootstrap_servers  — where Kafka is running
      value_serializer   — converts our Python dict to bytes (JSON string → UTF-8)
      acks='all'         — wait for ALL replicas to confirm before success
                           (slower but safe; use acks=1 for higher throughput)
      retries=3          — retry up to 3 times on transient failures
      linger_ms=10       — wait up to 10ms to batch small messages together
    """
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=10,
    )

    print(f"Producer started. Sending ~{EVENTS_PER_SECOND} events/sec to '{TOPIC_RAW_LOGS}'")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            event = make_log_event()

            # All events go to logs.raw
            future = producer.send(TOPIC_RAW_LOGS, value=event)
            future.add_callback(on_send_success)
            future.add_errback(on_send_error)

            # Errors also go to a dedicated topic for faster alerting
            if event["level"] in ("ERROR", "CRITICAL"):
                producer.send(TOPIC_ERRORS, value=event)
                print(f"  ⚠ Error event routed to {TOPIC_ERRORS}: {event['message'][:60]}")

            time.sleep(1 / EVENTS_PER_SECOND)

    except KeyboardInterrupt:
        print("\nShutting down producer...")
    finally:
        # flush() ensures all buffered messages are sent before exit
        producer.flush()
        producer.close()
        print("Producer closed.")


if __name__ == "__main__":
    run()
