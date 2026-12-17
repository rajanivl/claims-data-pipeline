"""
Streaming producer: sends claim lifecycle events to Kafka.

Each claim moves Filed -> Assessed -> Approved -> Paid. Every event:
  - is keyed by claim_id, so a claim's events stay in order (same partition)
  - has a unique event_id, so the consumer can skip duplicates (idempotency)
Some deliberately bad events are mixed in to exercise the dead-letter topic.

Run (project folder, .venv active, `docker compose up -d` running):
    python -m pipeline.producer                     # 25 claims, some bad events
    python -m pipeline.producer --claims 100 --bad-every 0
Settings come from environment variables (config outside the code, as on Day 7):
    KAFKA_BOOTSTRAP  (default localhost:9092)
"""

import argparse
import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

TOPIC = "claims.events"
STATUSES = ["Filed", "Assessed", "Approved", "Paid"]
CLAIM_TYPES = ["auto", "property", "injury"]

# Policies P-1001 .. P-1050. Tuesday's batch policy file uses the same numbers,
# so the streaming and batch data can be joined in dbt on Wednesday.
POLICIES = [f"P-{n}" for n in range(1001, 1051)]

# Broken events, one of these is sent every --bad-every claims
BAD_EVENTS = [
    "{this is not valid json",
    json.dumps({"claim_id": "C-BAD-1", "status": "Filed"}),                          # missing fields
    json.dumps({"event_id": "x1", "claim_id": "C-BAD-2", "status": "Lost",           # invalid status
                "event_time": "2026-12-14T09:00:00+00:00"}),
    json.dumps({"event_id": "x2", "claim_id": "C-BAD-3", "status": "Filed",          # negative amount
                "amount": -500, "event_time": "2026-12-14T09:00:00+00:00"}),
]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--claims", type=int, default=25, help="number of claims to send")
    parser.add_argument("--bad-every", type=int, default=6,
                        help="send one broken event every N claims (0 = never)")
    parser.add_argument("--start", type=int, default=1, help="first claim number")
    args = parser.parse_args()

    producer = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        "enable.idempotence": True,     # no duplicates from producer retries
        "acks": "all",
        "linger.ms": 5,
    })
    delivered = {"ok": 0, "failed": 0}

    def on_delivery(err, msg):
        delivered["failed" if err else "ok"] += 1
        if err:
            print(f"  delivery failed for {msg.key()}: {err}")

    rng = random.Random(42)
    base = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    bad_index = 0

    for n in range(args.start, args.start + args.claims):
        claim_id = f"C-{10000 + n}"
        policy = rng.choice(POLICIES)
        claim_type = rng.choice(CLAIM_TYPES)
        amount = round(rng.uniform(500, 45000), 2)
        # Not every claim gets all the way to Paid yet
        last_step = rng.randint(1, len(STATUSES))

        for step, status in enumerate(STATUSES[:last_step]):
            event = {
                "event_id": str(uuid.uuid4()),
                "claim_id": claim_id,
                "policy_number": policy,
                "claim_type": claim_type,
                "status": status,
                "amount": amount,
                "event_time": (base + timedelta(hours=n, days=step)).isoformat(),
            }
            producer.produce(TOPIC, key=claim_id, value=json.dumps(event), on_delivery=on_delivery)
            producer.poll(0)

        if args.bad_every and n % args.bad_every == 0:
            bad = BAD_EVENTS[bad_index % len(BAD_EVENTS)]
            bad_index += 1
            producer.produce(TOPIC, key=claim_id, value=bad, on_delivery=on_delivery)
            producer.poll(0)

    producer.flush()
    print(f"Sent {delivered['ok']} messages to '{TOPIC}' "
          f"({bad_index} deliberately bad, {delivered['failed']} failed).")


if __name__ == "__main__":
    main()
