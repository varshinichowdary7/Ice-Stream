"""
Kafka producer: stream generated checkout events into `checkout.events.raw`.

This is the pipeline's **Ingest** stage. It produces deterministic mock events
(see events.py) to Kafka at a target rate, forever or for a fixed count. The
observability service consumes this topic, validates each record, and routes it
onward. `--dry-run` prints the events as JSON instead of producing, so you can
inspect the stream (and the injected anomalies) without a broker.

    python -m generator.produce --rate 200            # stream to Kafka
    python -m generator.produce --dry-run --count 20  # just show the events
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time

from .events import AnomalySchedule, make_event


def _load_env() -> None:
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except Exception:
        pass


def _delivery_report(err, msg) -> None:
    if err is not None:
        sys.stderr.write(f"delivery failed: {err}\n")


def main(argv=None) -> int:
    _load_env()
    ap = argparse.ArgumentParser(description="Stream mock checkout events to Kafka.")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default=os.getenv("TOPIC_RAW", "checkout.events.raw"))
    ap.add_argument("--rate", type=float, default=float(os.getenv("GEN_RATE", "200")),
                    help="events per second (0 = as fast as possible)")
    ap.add_argument("--seed", type=int, default=int(os.getenv("GEN_SEED", "42")))
    ap.add_argument("--count", type=int, default=0, help="number of events (0 = run forever)")
    ap.add_argument("--dry-run", action="store_true", help="print events instead of producing to Kafka")
    args = ap.parse_args(argv)

    schedule = AnomalySchedule()
    interval = 1.0 / args.rate if args.rate > 0 else 0.0
    stop = {"flag": False}

    def _handle(_sig, _frame):
        stop["flag"] = True

    signal.signal(signal.SIGINT, _handle)

    producer = None
    if not args.dry_run:
        from confluent_kafka import Producer  # imported lazily so --dry-run needs no broker

        producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 50})

    sent = 0
    index = 0
    try:
        while not stop["flag"] and (args.count == 0 or sent < args.count):
            event = make_event(index, seed=args.seed, schedule=schedule)
            payload = json.dumps(event)
            key = str(event.get("order_id") or event.get("event_id") or index)

            if args.dry_run:
                print(payload)
            else:
                producer.produce(args.topic, key=key.encode(), value=payload.encode(),
                                 callback=_delivery_report)
                producer.poll(0)
                if sent % 1000 == 0 and sent:
                    sys.stderr.write(f"produced {sent} events to {args.topic}\n")

            sent += 1
            index += 1
            if interval:
                time.sleep(interval)
    finally:
        if producer is not None:
            producer.flush(10)

    sys.stderr.write(f"done: produced {sent} events\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
