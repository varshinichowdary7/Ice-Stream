"""
The observability service — the live Process stage of the pipeline.

It consumes the raw Kafka stream, validates every record with the rules engine,
and lets the circuit breaker decide where each record goes:
  * clean  -> checkout.events.clean  (Flink appends to the Iceberg main table)
  * bad, or anything while the breaker is tripped -> checkout.events.dlq
    (Flink appends to the Iceberg DLQ table) — the main table stays protected.

It keeps the running pipeline state + incident log and serves them over HTTP:
  GET  /health      — liveness
  GET  /state       — the full snapshot the dashboard draws (graph, totals, incidents)
  GET  /incidents   — just the incident log
  WS   /ws          — pushes the snapshot continuously for the live dashboard

Run (with the Docker stack up + topics created):
    uvicorn observability.service:app --port 8020

The Kafka consumer runs in a background thread; the pure state it updates
(PipelineMonitor) is what the HTTP layer serves, so the two never block.
"""

from __future__ import annotations

import asyncio
import json
import threading
from datetime import datetime, timezone

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from generator.events import EXPECTED_COLUMNS

from . import config
from .breaker import BreakerConfig
from .pipeline import default_monitor

MONITOR = default_monitor(
    EXPECTED_COLUMNS,
    BreakerConfig(
        window_size=config.WINDOW_SIZE,
        error_threshold=config.ERROR_RATE_THRESHOLD,
        recover_windows=config.RECOVER_WINDOWS,
    ),
)

_stop = threading.Event()
_consumer_thread: threading.Thread | None = None


def _produce(producer, topic: str, value: bytes) -> None:
    """Produce, draining the local queue and retrying once if it is full."""
    try:
        producer.produce(topic, value=value)
    except BufferError:
        producer.poll(0.5)
        producer.produce(topic, value=value)


def _consume_loop() -> None:
    """Background thread: raw Kafka -> validate -> route to clean/dlq topics."""
    from confluent_kafka import Consumer, Producer

    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": "icestream-observability",
        "auto.offset.reset": "latest",     # only new events once the service starts
        "enable.auto.commit": True,
    })
    producer = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "linger.ms": 50})
    consumer.subscribe([config.TOPIC_RAW])

    try:
        while not _stop.is_set():
            msg = consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            raw = msg.value()
            raw_text = raw.decode("utf-8", "replace")

            try:
                record = json.loads(raw)
                if not isinstance(record, dict):
                    raise ValueError("JSON payload is not an object")
                result = MONITOR.process(record)
            except (json.JSONDecodeError, ValueError):
                record = {}
                result = MONITOR.process(record)
                result["violations"] = ["unparseable or non-object JSON"]

            if result["route"] == "clean":
                _produce(producer, config.TOPIC_CLEAN, raw)
            else:
                dlq = {
                    "ingest_time": datetime.now(timezone.utc).isoformat(),
                    "event_id": record.get("event_id"),
                    "raw_payload": raw_text,
                    "violations": "; ".join(result["violations"]) or "quarantined while breaker open",
                }
                _produce(producer, config.TOPIC_DLQ, json.dumps(dlq).encode())
            producer.poll(0)
    finally:
        producer.flush(5)
        consumer.close()


app = FastAPI(title="IceStream Observability", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def _startup() -> None:
    global _consumer_thread
    if config.CONSUMER_ENABLED:
        _stop.clear()
        _consumer_thread = threading.Thread(target=_consume_loop, name="kafka-consumer", daemon=True)
        _consumer_thread.start()


@app.on_event("shutdown")
def _shutdown() -> None:
    _stop.set()


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "consumer": config.CONSUMER_ENABLED}


@app.get("/state")
def state() -> dict:
    return MONITOR.snapshot()


@app.get("/incidents")
def incidents() -> dict:
    return {"incidents": MONITOR.snapshot()["incidents"]}


@app.websocket("/ws")
async def ws(websocket: WebSocket) -> None:
    await websocket.accept()
    try:
        while True:
            await websocket.send_json(MONITOR.snapshot())
            await asyncio.sleep(0.3)
    except WebSocketDisconnect:
        pass
