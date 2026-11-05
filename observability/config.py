"""Runtime configuration for the observability service (from .env / environment)."""

from __future__ import annotations

import os

try:
    from dotenv import load_dotenv

    load_dotenv()
except Exception:
    pass

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_RAW = os.getenv("TOPIC_RAW", "checkout.events.raw")
TOPIC_CLEAN = os.getenv("TOPIC_CLEAN", "checkout.events.clean")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "checkout.events.dlq")

ERROR_RATE_THRESHOLD = float(os.getenv("ERROR_RATE_THRESHOLD", "0.02"))
WINDOW_SIZE = int(os.getenv("WINDOW_SIZE", "200"))
RECOVER_WINDOWS = int(os.getenv("BREAKER_RECOVER_WINDOWS", "2"))

API_HOST = os.getenv("API_HOST", "0.0.0.0")
API_PORT = int(os.getenv("API_PORT", "8020"))

# Set to disable the Kafka consumer (e.g. to run the API standalone).
CONSUMER_ENABLED = os.getenv("ICESTREAM_NO_CONSUMER", "") == ""
