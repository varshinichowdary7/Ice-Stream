"""
Event-generator determinism + injected anomalies (Phase 1).

The generator is the seeded source of truth for every downstream test: the same
seed must replay the identical stream, and each anomaly window must reliably
produce the failure mode the observability pipeline is meant to catch.
"""

import numbers

from generator.events import (
    AnomalySchedule,
    CheckoutEvent,
    EXPECTED_COLUMNS,
    TAX_RATE,
    generate_events,
    make_event,
)

SCHED = AnomalySchedule()


def _clean_index(cycle_offset: int) -> int:
    """An index whose cycle offset is outside every anomaly window."""
    assert SCHED.kind(cycle_offset) is None, cycle_offset
    return cycle_offset


def _has_canonical_schema(evt: dict) -> bool:
    """Exact column set and correct scalar types (no coercion)."""
    if tuple(evt.keys()) != EXPECTED_COLUMNS:
        return False
    if isinstance(evt["quantity"], bool) or not isinstance(evt["quantity"], int):
        return False
    for col in ("unit_price", "subtotal", "shipping_amount", "total_amount"):
        if not isinstance(evt[col], numbers.Real) or isinstance(evt[col], bool):
            return False
    if not (evt["tax_amount"] is None or isinstance(evt["tax_amount"], numbers.Real)):
        return False
    return True


# ── Determinism ──────────────────────────────────────────────────────────────
def test_same_seed_same_event():
    assert make_event(777, seed=42) == make_event(777, seed=42)


def test_stream_is_reproducible():
    a = list(generate_events(500, seed=42))
    b = list(generate_events(500, seed=42))
    assert a == b


def test_different_seed_changes_stream():
    assert make_event(100, seed=1) != make_event(100, seed=2)


# ── Clean events ─────────────────────────────────────────────────────────────
def test_clean_events_are_valid_and_consistent():
    idx = _clean_index(10)
    evt = make_event(idx)
    assert _has_canonical_schema(evt)
    assert evt["tax_amount"] is not None
    # totals add up, and the model accepts it
    expected_total = round(evt["subtotal"] + evt["tax_amount"] + evt["shipping_amount"], 2)
    assert abs(evt["total_amount"] - expected_total) < 1e-6
    assert abs(evt["tax_amount"] - round(evt["subtotal"] * TAX_RATE, 2)) < 1e-6
    CheckoutEvent(**evt)  # pydantic contract holds


def test_all_clean_offsets_are_canonical():
    for offset in (0, 100, 300, 599, 999):
        assert SCHED.kind(offset) is None
        assert _has_canonical_schema(make_event(offset)), offset


# ── null_tax window ──────────────────────────────────────────────────────────
def test_null_tax_window_injects_about_half_nulls():
    lo, hi = SCHED.null_window
    events = [make_event(i) for i in range(lo, hi)]
    nulls = sum(1 for e in events if e.get("tax_amount") is None)
    frac = nulls / len(events)
    assert 0.3 < frac < 0.7, f"expected ~50% null tax, got {frac:.2f}"
    # null_tax only nulls the value; the schema stays intact
    assert all(tuple(e.keys()) == EXPECTED_COLUMNS for e in events)


def test_no_nulls_outside_null_window():
    # A clean stretch right before the null window has no null tax.
    assert all(make_event(i)["tax_amount"] is not None for i in range(400, 600))


# ── schema_drift window ──────────────────────────────────────────────────────
def test_schema_drift_window_is_never_canonical():
    lo, hi = SCHED.drift_window
    for i in range(lo, hi):
        assert not _has_canonical_schema(make_event(i)), i


def test_schema_drift_covers_each_variant():
    lo, hi = SCHED.drift_window
    seen = set()
    for i in range(lo, hi):
        keys = set(make_event(i).keys())
        if "taxAmount" in keys:
            seen.add("rename_tax")
        elif "promo_code" in keys:
            seen.add("extra_field")
        elif "shipping_amount" not in keys:
            seen.add("drop_shipping")
        elif not isinstance(make_event(i)["unit_price"], numbers.Real):
            seen.add("stringify_price")
    assert seen == {"rename_tax", "extra_field", "drop_shipping", "stringify_price"}


# ── out_of_range window ──────────────────────────────────────────────────────
def test_out_of_range_keeps_schema_but_breaks_values():
    lo, hi = SCHED.range_window
    violations = 0
    for i in range(lo, hi):
        evt = make_event(i)
        assert _has_canonical_schema(evt), i  # columns/types still valid
        if evt["total_amount"] < 0 or evt["quantity"] <= 0 or evt["unit_price"] < 0:
            violations += 1
    assert violations == (hi - lo)  # every record in the window violates a value rule


# ── cyclic schedule ──────────────────────────────────────────────────────────
def test_anomalies_repeat_each_cycle():
    # The same offset in the next cycle produces the same anomaly kind.
    for offset in (610, 820, 910, 50):
        assert SCHED.kind(offset) == SCHED.kind(offset + SCHED.cycle)
