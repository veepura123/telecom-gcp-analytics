"""
Publishes synthetic SMS events to the telecom-sms-events Pub/Sub topic.

Usage:
    python simulator/sms_publisher.py --project telecom-analytics-platform
    python simulator/sms_publisher.py --project telecom-analytics-platform --rate 3 --duration 60
"""

import argparse
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1

TOPIC = "telecom-sms-events"
SMS_TYPES = ["P2P", "P2P", "P2A", "A2P"]   # weighted toward P2P
STATUSES = ["DELIVERED", "DELIVERED", "DELIVERED", "FAILED", "PENDING"]
CELL_TOWERS = [f"TOWER-{str(i).zfill(3)}" for i in range(1, 51)]


def _random_phone() -> str:
    return f"+1{random.randint(2000000000, 9999999999)}"


def generate_event() -> dict:
    return {
        "sms_id": f"SMS-LIVE-{uuid.uuid4().hex[:10].upper()}",
        "sender_number": _random_phone(),
        "receiver_number": _random_phone(),
        "sent_at": datetime.now(timezone.utc).isoformat(),
        "message_length": random.randint(1, 160),
        "sms_type": random.choice(SMS_TYPES),
        "status": random.choice(STATUSES),
        "cell_tower_id": random.choice(CELL_TOWERS),
    }


def publish(project: str, rate: float, duration: int | None, dry_run: bool) -> None:
    topic_path = f"projects/{project}/topics/{TOPIC}"

    publisher = None if dry_run else pubsub_v1.PublisherClient()
    interval = 1.0 / rate
    start = time.monotonic()
    count = 0

    logging.info("Publishing SMS events to %s at %.1f msg/s", topic_path, rate)

    try:
        while True:
            if duration and (time.monotonic() - start) >= duration:
                break

            event = generate_event()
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

    logging.info("Done. Published %d SMS events in %.1fs", count, time.monotonic() - start)


def main():
    parser = argparse.ArgumentParser(description="SMS event publisher")
    parser.add_argument("--project", required=True)
    parser.add_argument("--rate", type=float, default=3.0, help="Events per second (default: 3)")
    parser.add_argument("--duration", type=int, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    publish(args.project, args.rate, args.duration, args.dry_run)


if __name__ == "__main__":
    main()
