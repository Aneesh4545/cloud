#!/usr/bin/env python3
"""Data generator for Project 30: Customer Churn Signal Detection."""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta

from google.cloud import pubsub_v1
from faker import Faker

fake = Faker()

CUSTOMERS = [f"CUST-{random.randint(10000,99999)}" for _ in range(30)]
EVENT_TYPES = ["login", "purchase", "support_ticket", "unsubscribe_email", "cancel_start", "app_open", "review"]
CHANNELS = ["web", "mobile", "email", "phone"]
TIERS = ["bronze", "silver", "gold", "platinum"]
CUST_TIERS = {c: random.choice(TIERS) for c in CUSTOMERS}
CHURNY_CUSTS = set(CUSTOMERS[:8])


def generate_record():
    """Generate a single customer behavior event."""
    now = datetime.utcnow()
    if random.random() < 0.10:
        now -= timedelta(minutes=random.randint(1, 5))

    cust = random.choice(CUSTOMERS)
    if cust in CHURNY_CUSTS:
        evt = random.choices(EVENT_TYPES, weights=[5, 2, 30, 20, 15, 5, 3], k=1)[0]
        days_since = random.randint(25, 60)
        session_dur = random.randint(5, 60)
    else:
        evt = random.choices(EVENT_TYPES, weights=[30, 20, 5, 2, 1, 30, 12], k=1)[0]
        days_since = random.randint(0, 15)
        session_dur = random.randint(60, 1200)

    return {
        "event_id": f"evt-{uuid.uuid4().hex[:10]}",
        "customer_id": cust,
        "event_type": evt,
        "channel": random.choice(CHANNELS),
        "session_duration_sec": session_dur if evt in ["login", "app_open"] else 0,
        "days_since_last_purchase": days_since,
        "loyalty_tier": CUST_TIERS[cust],
        "event_time": now.isoformat()
    }


def main():
    parser = argparse.ArgumentParser(description="Customer Churn Signal data generator")
    parser.add_argument("--project-id", required=True, help="GCP project ID")
    parser.add_argument("--duration", type=int, default=60, help="Duration in seconds (default: 60)")
    parser.add_argument("--rate", type=int, default=5, help="Messages per second (default: 5)")
    args = parser.parse_args()

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(args.project_id, "spark-30-churn-signals")

    print(f"Publishing to {topic_path} at {args.rate} msgs/sec for {args.duration}s")
    print("--- Preview (first 3 records) ---")

    sent = 0
    duplicates_pool = []
    start = time.time()

    while time.time() - start < args.duration:
        record = generate_record()

        if random.random() < 0.05 and duplicates_pool:
            record = random.choice(duplicates_pool).copy()
        else:
            duplicates_pool.append(record)
            if len(duplicates_pool) > 50:
                duplicates_pool.pop(0)

        data = json.dumps(record).encode("utf-8")
        publisher.publish(topic_path, data=data)
        sent += 1

        if sent <= 3:
            print(json.dumps(record, indent=2))

        time.sleep(1.0 / args.rate)

    print(f"\nDone. Published {sent} messages.")


if __name__ == "__main__":
    main()
