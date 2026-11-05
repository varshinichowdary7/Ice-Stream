"""
Circuit-breaker behaviour (Phase 5).

The breaker is the self-healing control: trip when quality drops, quarantine the
whole stream while degraded, and recover automatically after enough healthy
windows. These tests drive it with explicit bad/good sequences.
"""

from observability.breaker import (
    BreakerConfig,
    CircuitBreaker,
    RECOVERED,
    RECOVERING,
    REOPENED,
    State,
    TRIPPED,
)

CFG = BreakerConfig(window_size=10, error_threshold=0.2, recover_windows=2)


def _feed(breaker, bad_flags):
    return [breaker.record(b) for b in bad_flags]


def test_starts_closed_and_routes_per_record():
    b = CircuitBreaker(CFG)
    assert b.state is State.CLOSED
    assert b.record(False).route_to_dlq is False   # good -> main
    assert b.record(True).route_to_dlq is True      # bad -> dlq


def test_trips_when_window_error_rate_exceeds_threshold():
    b = CircuitBreaker(CFG)
    # window of 10 with 5 bad = 50% > 20%
    decisions = _feed(b, [True, False] * 5)
    assert b.state is State.OPEN
    assert TRIPPED in decisions[-1].events
    assert decisions[-1].window_error_rate == 0.5


def test_while_open_all_records_quarantined():
    b = CircuitBreaker(CFG)
    _feed(b, [True] * 10)          # trip
    assert b.state is State.OPEN
    d = b.record(False)           # a perfectly good record...
    assert d.route_to_dlq is True  # ...is still quarantined while open


def test_auto_recovers_after_enough_healthy_windows():
    b = CircuitBreaker(CFG)
    _feed(b, [True] * 10)                     # window 1: trip -> OPEN
    assert b.state is State.OPEN
    d1 = _feed(b, [False] * 10)[-1]           # window 2: healthy -> HALF_OPEN
    assert b.state is State.HALF_OPEN
    assert RECOVERING in d1.events
    d2 = _feed(b, [False] * 10)[-1]           # window 3: healthy -> CLOSED
    assert b.state is State.CLOSED
    assert RECOVERED in d2.events
    assert b.record(False).route_to_dlq is False  # main table open again


def test_relapse_during_recovery_reopens():
    b = CircuitBreaker(CFG)
    _feed(b, [True] * 10)              # OPEN
    _feed(b, [False] * 10)            # HALF_OPEN
    assert b.state is State.HALF_OPEN
    d = _feed(b, [True] * 10)[-1]     # bad again -> back to OPEN
    assert b.state is State.OPEN
    assert REOPENED in d.events


def test_small_error_below_threshold_does_not_trip():
    b = CircuitBreaker(CFG)
    _feed(b, [True] + [False] * 9)   # 10% < 20%
    assert b.state is State.CLOSED
    assert b.trips == 0


def test_windows_and_trips_counted():
    b = CircuitBreaker(CFG)
    _feed(b, [True] * 10)   # window 1 (trip)
    _feed(b, [True] * 10)   # window 2 (still open)
    assert b.windows_evaluated == 2
    assert b.trips == 1
