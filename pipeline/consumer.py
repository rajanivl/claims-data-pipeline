"""
Streaming consumer: Kafka 'claims.events' -> Postgres 'raw_claim_events'.

For each message:
  1. Validate it (pipeline/validation.py)
  2. Bad  -> publish to 'claims.dead-letter' with the reason in a header
  3. Good -> INSERT ... ON CONFLICT (event_id) DO NOTHING   (idempotent: no duplicates)
  4. Commit the Kafka offset only AFTER the database commit (at-least-once)
Stops cleanly on Ctrl+C or a termination signal (what Kubernetes sends during a
rolling update), committing what it finished.

Run (project folder, .venv active, `docker compose up -d` running):
    python -m pipeline.consumer
Settings from environment variables:
    KAFKA_BOOTSTRAP  (default localhost:9092)
    DATABASE_URL     (default postgresql://claims:claims@localhost:5432/claims)
    CONSUMER_GROUP   (default claims-raw-loader)
"""

import os
import signal

import psycopg
from confluent_kafka import Consumer, Producer

from pipeline.validation import validate_event

TOPIC = "claims.events"
DLQ_TOPIC = "claims.dead-letter"

INSERT_SQL = """
INSERT INTO raw_claim_events
    (event_id, claim_id, policy_number, claim_type, status, amount, event_time,
     kafka_partition, kafka_offset)
VALUES (%(event_id)s, %(claim_id)s, %(policy_number)s, %(claim_type)s, %(status)s,
        %(amount)s, %(event_time)s, %(kafka_partition)s, %(kafka_offset)s)
ON CONFLICT (event_id) DO NOTHING
"""

running = True


def stop(signum, frame):
    global running
    running = False


def main():
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    db = psycopg.connect(os.getenv("DATABASE_URL",
                                   "postgresql://claims:claims@localhost:5432/claims"),
                         autocommit=True)   # each insert runs in its own explicit transaction below
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": os.getenv("CONSUMER_GROUP", "claims-raw-loader"),
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    dlq = Producer({"bootstrap.servers": bootstrap})
    consumer.subscribe([TOPIC])

    counts = {"saved": 0, "duplicate": 0, "dead_letter": 0}
    print(f"Loading '{TOPIC}' into raw_claim_events... Ctrl+C to stop.")

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Kafka error: {msg.error()}")
                continue

            where = f"p{msg.partition()}@{msg.offset()}"
            event, error = validate_event(msg.value())

            if error:
                dlq.produce(DLQ_TOPIC, key=msg.key(), value=msg.value(),
                            headers={"error": error, "source": f"{TOPIC} {where}"})
                dlq.flush()
                counts["dead_letter"] += 1
                print(f"  {where}  DEAD-LETTER  {error}")
            else:
                row = {
                    "event_id": event["event_id"],
                    "claim_id": event["claim_id"],
                    "policy_number": event.get("policy_number"),
                    "claim_type": event.get("claim_type"),
                    "status": event["status"],
                    "amount": event.get("amount"),
                    "event_time": event["event_time"],
                    "kafka_partition": msg.partition(),
                    "kafka_offset": msg.offset(),
                }
                with db.transaction():
                    inserted = db.execute(INSERT_SQL, row).rowcount
                if inserted:
                    counts["saved"] += 1
                    print(f"  {where}  SAVED        {row['claim_id']} {row['status']}")
                else:
                    counts["duplicate"] += 1
                    print(f"  {where}  DUPLICATE    {row['claim_id']} {row['status']} (skipped)")

            # Only now is the message fully handled -> commit its offset
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()     # leaves the group cleanly so partitions rebalance fast
        db.close()
        print(f"\nStopped. {counts['saved']} saved, {counts['duplicate']} duplicates skipped, "
              f"{counts['dead_letter']} sent to dead-letter.")


if __name__ == "__main__":
    main()
