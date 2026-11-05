"""
The circuit breaker — the "self-healing" control logic.

It watches the data-quality error rate over fixed-size windows and decides, per
record, whether that record may reach the lakehouse's main table or must be
quarantined to the DLQ. The spec: *"if the error rate exceeds 2%, route the
incoming stream to a Dead-Letter Queue instead of the main table"* — and recover
automatically, with no human intervention.

States:
  * CLOSED    — healthy. Good records flow to the main table; only bad records
                go to the DLQ (normal per-record routing).
  * OPEN      — tripped. The error rate crossed the threshold, so the whole
                incoming stream is quarantined to the DLQ and the main table is
                protected. The breaker keeps measuring quality underneath.
  * HALF_OPEN — recovering. A window came back healthy; the stream is still
                quarantined (nothing risky reaches main) while the breaker waits
                for `recover_windows` consecutive healthy windows before closing.
                A single bad window sends it back to OPEN.

This is pure logic: feed it a boolean "is this record bad?" per record and it
returns a routing decision plus any state-transition events. No Kafka, no I/O —
so the trip/recover behaviour is fully unit-testable.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class State(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


# State-transition events the breaker emits at a window boundary.
TRIPPED = "tripped"        # CLOSED -> OPEN
RECOVERING = "recovering"  # OPEN -> HALF_OPEN (first healthy window)
RECOVERED = "recovered"    # HALF_OPEN -> CLOSED (enough healthy windows)
REOPENED = "reopened"      # HALF_OPEN -> OPEN (relapse)


@dataclass(frozen=True)
class BreakerConfig:
    window_size: int = 200       # records per evaluation window
    error_threshold: float = 0.02  # trip above 2% bad in a window
    recover_windows: int = 2     # consecutive healthy windows needed to close


@dataclass(frozen=True)
class Decision:
    route_to_dlq: bool           # True => quarantine this record
    state: str                   # breaker state after this record
    events: tuple = ()           # transitions that fired on this record (usually empty)
    window_error_rate: float | None = None  # set when a window just closed


@dataclass
class CircuitBreaker:
    config: BreakerConfig = field(default_factory=BreakerConfig)
    state: State = State.CLOSED
    _window_total: int = 0
    _window_bad: int = 0
    _healthy_streak: int = 0
    last_window_error_rate: float = 0.0
    windows_evaluated: int = 0
    trips: int = 0

    def record(self, is_bad: bool) -> Decision:
        """Account for one record and return how to route it."""
        self._window_total += 1
        if is_bad:
            self._window_bad += 1

        # While tripped or recovering, nothing reaches the main table.
        route_to_dlq = is_bad or self.state is not State.CLOSED

        events: list[str] = []
        window_rate = None
        if self._window_total >= self.config.window_size:
            window_rate = self._window_bad / self._window_total
            events = self._close_window(window_rate)
            self.last_window_error_rate = window_rate
            self.windows_evaluated += 1
            self._window_total = 0
            self._window_bad = 0
            # A transition can change routing for the records that follow, but the
            # current record's routing was already decided above for THIS state.

        return Decision(route_to_dlq, self.state.value, tuple(events), window_rate)

    def _close_window(self, rate: float) -> list[str]:
        healthy = rate <= self.config.error_threshold
        events: list[str] = []

        if self.state is State.CLOSED:
            if not healthy:
                self.state = State.OPEN
                self.trips += 1
                events.append(TRIPPED)

        elif self.state is State.OPEN:
            if healthy:
                self.state = State.HALF_OPEN
                self._healthy_streak = 1
                events.append(RECOVERING)
                if self._healthy_streak >= self.config.recover_windows:
                    self.state = State.CLOSED
                    events.append(RECOVERED)

        elif self.state is State.HALF_OPEN:
            if healthy:
                self._healthy_streak += 1
                if self._healthy_streak >= self.config.recover_windows:
                    self.state = State.CLOSED
                    events.append(RECOVERED)
            else:
                self.state = State.OPEN
                self._healthy_streak = 0
                events.append(REOPENED)

        return events

    @property
    def current_partial_rate(self) -> float:
        """Error rate of the window in progress (for a live readout)."""
        return self._window_bad / self._window_total if self._window_total else 0.0
