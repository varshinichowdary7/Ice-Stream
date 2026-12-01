"""
Pipeline monitor — ties the rules engine and the circuit breaker together, keeps
the running counters and the incident log, and renders the live pipeline graph
the dashboard draws.

For each record it: validates (rules), routes (breaker), updates totals, and —
when the breaker trips or recovers — opens or closes an incident (so the UI can
show *why* a pipeline was paused and *when* it resumed). `snapshot()` returns a
single JSON-able view of everything: breaker state, totals, error rates, the
Ingest -> Process -> Serve graph with per-node status, and the incidents.

Pure and synchronous — the Kafka/HTTP service (service.py) just feeds it records
and serves its snapshot, so all of this is unit-testable without a broker.
"""

from __future__ import annotations

import threading
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

from .breaker import BreakerConfig, CircuitBreaker, RECOVERED, REOPENED, TRIPPED
from .rules import RuleSuite, default_checkout_suite


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class Incident:
    id: int
    opened_at: str
    reason: str
    trigger_error_rate: float
    peak_error_rate: float
    closed_at: str | None = None
    records_quarantined: int = 0


class PipelineMonitor:
    def __init__(self, suite: RuleSuite, breaker: CircuitBreaker | None = None, now_fn=_utcnow):
        self.suite = suite
        self.breaker = breaker or CircuitBreaker()
        self._now = now_fn
        self._lock = threading.Lock()

        self.processed = 0
        self.clean = 0
        self.quarantined = 0
        self.incidents: list[Incident] = []
        self._incident_seq = 0
        self._open_incident: Incident | None = None

    # ── per-record processing ────────────────────────────────────────────────
    def process(self, record: dict) -> dict:
        """Validate + route one record; update state. Returns the routing result."""
        with self._lock:
            violations = self.suite.validate(record)
            is_bad = bool(violations)
            decision = self.breaker.record(is_bad)

            self.processed += 1
            if decision.route_to_dlq:
                self.quarantined += 1
            else:
                self.clean += 1

            if decision.window_error_rate is not None and self._open_incident is not None:
                self._open_incident.peak_error_rate = max(
                    self._open_incident.peak_error_rate, decision.window_error_rate
                )
            if decision.route_to_dlq and RECOVERED in decision.events and self._open_incident is not None:
                self._open_incident.records_quarantined += 1
            for event in decision.events:
                self._handle_event(event, decision)
            if self._open_incident is not None and decision.route_to_dlq:
                self._open_incident.records_quarantined += 1

            return {
                "route": "dlq" if decision.route_to_dlq else "clean",
                "is_bad": is_bad,
                "violations": [str(v) for v in violations],
                "state": decision.state,
                "events": list(decision.events),
            }

    def _handle_event(self, event: str, decision) -> None:
        if event == TRIPPED:
            self._incident_seq += 1
            rate = decision.window_error_rate or 0.0
            self._open_incident = Incident(
                id=self._incident_seq,
                opened_at=self._now(),
                reason=(
                    f"error rate {rate:.1%} exceeded threshold "
                    f"{self.breaker.config.error_threshold:.0%}"
                ),
                trigger_error_rate=rate,
                peak_error_rate=rate,
            )
            self.incidents.append(self._open_incident)
        elif event == RECOVERED and self._open_incident is not None:
            self._open_incident.closed_at = self._now()
            self._open_incident = None
        # RECOVERING / REOPENED keep the same incident open (still degraded).

    # ── live view for the API / dashboard ────────────────────────────────────
    def snapshot(self) -> dict:
        with self._lock:
            state = self.breaker.state.value
            tripped = state != "closed"
            return {
                "state": state,
                "healthy": not tripped,
                "totals": {
                    "processed": self.processed,
                    "clean": self.clean,
                    "quarantined": self.quarantined,
                },
                "window_error_rate": round(self.breaker.last_window_error_rate, 4),
                "current_error_rate": round(self.breaker.current_partial_rate, 4),
                "windows_evaluated": self.breaker.windows_evaluated,
                "trips": self.breaker.trips,
                "config": {
                    "window_size": self.breaker.config.window_size,
                    "error_threshold": self.breaker.config.error_threshold,
                    "recover_windows": self.breaker.config.recover_windows,
                },
                "graph": self._graph(tripped),
                "open_incident": asdict(self._open_incident) if self._open_incident else None,
                "incidents": [asdict(i) for i in reversed(self.incidents)][:25],
            }

    def _graph(self, tripped: bool) -> dict:
        nodes = [
            {"id": "ingest", "label": "Ingest", "sublabel": "Kafka · events.raw", "status": "healthy"},
            {"id": "process", "label": "Process", "sublabel": "Rules + Circuit Breaker",
             "status": "quarantined" if tripped else "healthy"},
            {"id": "serve", "label": "Serve", "sublabel": "Iceberg · events",
             "status": "paused" if tripped else "healthy"},
            {"id": "dlq", "label": "Dead-Letter Queue", "sublabel": "Iceberg · events_dlq",
             "status": "active" if tripped else "idle"},
        ]
        edges = [
            {"id": "ingest-process", "source": "ingest", "target": "process", "status": "active"},
            {"id": "process-serve", "source": "process", "target": "serve",
             "status": "paused" if tripped else "active"},
            {"id": "process-dlq", "source": "process", "target": "dlq",
             "status": "active" if tripped else "idle"},
        ]
        return {"nodes": nodes, "edges": edges}


def default_monitor(columns, breaker_config: BreakerConfig | None = None, now_fn=_utcnow) -> PipelineMonitor:
    return PipelineMonitor(
        default_checkout_suite(columns),
        CircuitBreaker(breaker_config or BreakerConfig()),
        now_fn=now_fn,
    )
