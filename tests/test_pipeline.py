"""
Pipeline-monitor behaviour (Phase 5).

The monitor must route records correctly, keep accurate totals, open/close
incidents on trip/recover, and render a graph whose node statuses reflect whether
the pipeline is quarantined. Driven end-to-end with the real generator stream.
"""

from generator.events import EXPECTED_COLUMNS, generate_events
from observability.breaker import BreakerConfig
from observability.pipeline import PipelineMonitor, default_monitor
from observability.rules import default_checkout_suite


def _clock():
    n = {"t": 0}

    def now():
        n["t"] += 1
        return f"2026-11-04T00:00:{n['t']:02d}+00:00"

    return now


def _monitor(window=100):
    return default_monitor(
        EXPECTED_COLUMNS,
        BreakerConfig(window_size=window, error_threshold=0.02, recover_windows=2),
        now_fn=_clock(),
    )


def test_clean_record_routes_to_clean():
    m = _monitor()
    out = m.process(make := next(generate_events(1, start_index=0)))
    assert out["route"] == "clean"
    assert out["is_bad"] is False


def test_bad_record_routes_to_dlq_with_reasons():
    m = _monitor()
    # index 615 is inside the null-tax window; grab one with null tax
    rec = next(e for e in generate_events(200, start_index=600) if e.get("tax_amount") is None)
    out = m.process(rec)
    assert out["route"] == "dlq"
    assert out["is_bad"] is True
    assert any("not_be_null" in v for v in out["violations"])


def test_totals_add_up():
    m = _monitor()
    for e in generate_events(1000, start_index=0):
        m.process(e)
    snap = m.snapshot()
    t = snap["totals"]
    assert t["processed"] == 1000
    assert t["clean"] + t["quarantined"] == 1000
    assert t["quarantined"] > 0


def test_trip_opens_incident_and_graph_shows_quarantine():
    m = _monitor(window=100)
    # Feed the anomaly-heavy region so a window exceeds 2%.
    for e in generate_events(1000, start_index=0):
        m.process(e)
    snap = m.snapshot()
    assert snap["trips"] >= 1
    assert len(snap["incidents"]) >= 1
    inc = snap["incidents"][0]
    assert inc["reason"].startswith("error rate")
    assert inc["trigger_error_rate"] > 0.02
    # When tripped the serve edge is paused and the process node quarantined.
    if not snap["healthy"]:
        serve = next(n for n in snap["graph"]["nodes"] if n["id"] == "serve")
        assert serve["status"] == "paused"


def test_recovery_closes_incident():
    m = _monitor(window=50)
    # Many clean records close any incident the anomaly region opened.
    for e in generate_events(2000, start_index=0):
        m.process(e)
    for e in generate_events(400, start_index=0):  # a long clean stretch (offsets 0-399)
        m.process(e)
    snap = m.snapshot()
    # At least one incident should have both opened and closed timestamps.
    assert any(i["closed_at"] is not None for i in snap["incidents"])


def test_incident_counts_record_quarantined_on_recovery():
    m = default_monitor(
        EXPECTED_COLUMNS,
        BreakerConfig(window_size=2, error_threshold=0.5, recover_windows=2),
        now_fn=_clock(),
    )
    bad = next(e for e in generate_events(200, start_index=600) if e.get("tax_amount") is None)
    clean = next(generate_events(1, start_index=0))

    for _ in range(2):
        m.process(dict(bad))
    recovery_routes = [m.process(dict(clean))["route"] for _ in range(4)]

    incident = m.snapshot()["incidents"][0]
    assert incident["closed_at"] is not None
    assert recovery_routes == ["dlq"] * 4
    assert incident["records_quarantined"] == 5  # trip record + all recovery records


def test_while_tripped_good_records_are_quarantined():
    # A tiny window + low threshold makes the breaker trip fast; then even a
    # clean record must be quarantined (main table protected).
    m = default_monitor(
        EXPECTED_COLUMNS,
        BreakerConfig(window_size=4, error_threshold=0.01, recover_windows=2),
        now_fn=_clock(),
    )
    bad = next(e for e in generate_events(200, start_index=600) if e.get("tax_amount") is None)
    for _ in range(4):
        m.process(dict(bad))        # trip
    assert m.snapshot()["state"] == "open"
    clean = next(generate_events(1, start_index=0))
    assert m.process(clean)["route"] == "dlq"
