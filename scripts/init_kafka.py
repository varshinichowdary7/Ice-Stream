"""
Create the three IceStream topics (idempotent).

    python scripts/init_kafka.py

Topics:
    checkout.events.raw    — producer -> here; observability consumes
    checkout.events.clean  — good records; Flink -> Iceberg checkout.events
    checkout.events.dlq    — quarantined records; Flink -> Iceberg checkout.events_dlq
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def main() -> int:
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except Exception:
        pass

    from confluent_kafka.admin import AdminClient, NewTopic

    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    topics = [
        os.getenv("TOPIC_RAW", "checkout.events.raw"),
        os.getenv("TOPIC_CLEAN", "checkout.events.clean"),
        os.getenv("TOPIC_DLQ", "checkout.events.dlq"),
    ]

    admin = AdminClient({"bootstrap.servers": bootstrap})
    new_topics = [NewTopic(t, num_partitions=3, replication_factor=1) for t in topics]
    futures = admin.create_topics(new_topics)

    rc = 0
    for topic, fut in futures.items():
        try:
            fut.result()
            print(f"created topic: {topic}")
        except Exception as exc:  # noqa: BLE001
            if "already exists" in str(exc) or "TopicExistsError" in type(exc).__name__:
                print(f"topic already exists: {topic}")
            else:
                print(f"failed to create {topic}: {exc}", file=sys.stderr)
                rc = 1
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
