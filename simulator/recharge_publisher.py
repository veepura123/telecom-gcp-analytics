"""
Publishes synthetic recharge events to the telecom-recharge-events Pub/Sub topic.

Usage:
    python simulator/recharge_publisher.py --project telecom-analytics-platform
    python simulator/recharge_publisher.py --project telecom-analytics-platform --rate 10 --duration 60
"""

import argparse
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1

TOPIC = "telecom-recharge-events"

PAYMENT_METHODS = ["WALLET", "BANK_TRANSFER", "CREDIT_CARD", "DEBIT_CARD", "UPI"]
STATUSES = ["SUCCESS", "SUCCESS", "SUCCESS", "FAILED", "PENDING"]  # weighted toward SUCCESS
AMOUNT_RANGES = {
    "Low":     (5,   19),
    "Medium":  (20,  49),
    "High":    (50,  99),
    "Premium": (100, 500),
}
AMOUNT_WEIGHTS = [0.30, 0.40, 0.20, 0.10]


def generate_event(customer_pool: list[str]) -> dict:
    band = random.choices(list(AMOUNT_RANGES), weights=AMOUNT_WEIGHTS)[0]
    lo, hi = AMOUNT_RANGES[band]
    return {
        "transaction_id": f"TXN-LIVE-{uuid.uuid4().hex[:10].upper()}",
        "customer_id": random.choice(customer_pool),
        "amount": round(random.uniform(lo, hi), 2),
        "payment_method": random.choice(PAYMENT_METHODS),
        "recharge_date": datetime.now(timezone.utc).isoformat(),
        "status": random.choice(STATUSES),
    }


def publish(project: str, rate: float, duration: int | None, dry_run: bool) -> None:
    topic_path = f"projects/{project}/topics/{TOPIC}"
    customer_pool = [f"CUST{str(i).zfill(5)}" for i in range(1, 1001)]

    if dry_run:
        logging.info("Dry-run mode — printing events to stdout, not publishing")

    publisher = None if dry_run else pubsub_v1.PublisherClient()

    interval = 1.0 / rate
    start = time.monotonic()
    count = 0

    logging.info("Publishing to %s at %.1f msg/s (duration=%s)", topic_path, rate, duration or "∞")

    try:
        while True:
            if duration and (time.monotonic() - start) >= duration:
                break

            event = generate_event(customer_pool)
            payload = json.dumps(event).encode("utf-8")

            if dry_run:
                print(json.dumps(event, indent=2))
            else:
                future = publisher.publish(topic_path, payload)
                future.result()  # raises on publish error

            count += 1
            if count % 50 == 0:
                elapsed = time.monotonic() - start
                logging.info("Published %d events in %.1fs (%.1f msg/s)", count, elapsed, count / elapsed)

            time.sleep(interval)

    except KeyboardInterrupt:
        pass

    elapsed = time.monotonic() - start
    logging.info("Done. Published %d events in %.1fs", count, elapsed)


def main():
    parser = argparse.ArgumentParser(description="Recharge event publisher")
    parser.add_argument("--project", required=True, help="GCP project ID")
    parser.add_argument("--rate", type=float, default=1.0, help="Events per second (default: 1)")
    parser.add_argument("--duration", type=int, default=None, help="Run for N seconds then stop (default: run forever)")
    parser.add_argument("--dry-run", action="store_true", help="Print events to stdout instead of publishing")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    publish(args.project, args.rate, args.duration, args.dry_run)


if __name__ == "__main__":
    main()
