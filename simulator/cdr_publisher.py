"""
Publishes synthetic CDR events to the telecom-usage-events Pub/Sub topic.

Usage:
    python simulator/cdr_publisher.py --project telecom-analytics-platform
    python simulator/cdr_publisher.py --project telecom-analytics-platform --rate 5 --duration 60
"""

import argparse
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1

TOPIC = "telecom-usage-events"
CALL_TYPES = ["VOICE", "VOICE", "VOICE", "DATA", "SMS"]  # weighted toward VOICE
CELL_TOWERS = [f"TOWER-{str(i).zfill(3)}" for i in range(1, 51)]
COST_PER_SECOND = {"VOICE": 0.002, "DATA": 0.001, "SMS": 0.05}


def _random_phone() -> str:
    return f"+1{random.randint(2000000000, 9999999999)}"


def generate_event(customer_pool: list[str]) -> dict:
    call_type = random.choice(CALL_TYPES)
    duration = random.randint(5, 1800) if call_type == "VOICE" else random.randint(1, 300)
    cost = round(duration * COST_PER_SECOND.get(call_type, 0.002), 4)
    return {
        "cdr_id": f"CDR-LIVE-{uuid.uuid4().hex[:10].upper()}",
        "caller_number": _random_phone(),
        "receiver_number": _random_phone(),
        "call_start_time": datetime.now(timezone.utc).isoformat(),
        "call_duration_seconds": duration,
        "call_type": call_type,
        "cell_tower_id": random.choice(CELL_TOWERS),
        "call_cost": cost,
    }


def publish(project: str, rate: float, duration: int | None, dry_run: bool) -> None:
    topic_path = f"projects/{project}/topics/{TOPIC}"
    customer_pool = [f"CUST{str(i).zfill(5)}" for i in range(1, 1001)]

    publisher = None if dry_run else pubsub_v1.PublisherClient()
    interval = 1.0 / rate
    start = time.monotonic()
    count = 0

    logging.info("Publishing CDR events to %s at %.1f msg/s", topic_path, rate)

    try:
        while True:
            if duration and (time.monotonic() - start) >= duration:
                break

            event = generate_event(customer_pool)
            payload = json.dumps(event).encode("utf-8")

            if dry_run:
                print(json.dumps(event, indent=2))
            else:
                publisher.publish(topic_path, payload).result()

            count += 1
            if count % 50 == 0:
                elapsed = time.monotonic() - start
                logging.info("Published %d events in %.1fs (%.1f msg/s)", count, elapsed, count / elapsed)

            time.sleep(interval)

    except KeyboardInterrupt:
        pass

    logging.info("Done. Published %d CDR events in %.1fs", count, time.monotonic() - start)


def main():
    parser = argparse.ArgumentParser(description="CDR event publisher")
    parser.add_argument("--project", required=True)
    parser.add_argument("--rate", type=float, default=2.0, help="Events per second (default: 2)")
    parser.add_argument("--duration", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    publish(args.project, args.rate, args.duration, args.dry_run)


if __name__ == "__main__":
    main()
