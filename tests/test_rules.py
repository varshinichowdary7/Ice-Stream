"""
Rules-engine coverage (Phase 4).

The engine must cleanly separate good records from each injected anomaly — this is
what decides whether a record reaches the lakehouse or the DLQ. Tests drive it
with the real generator so the rules and the anomalies are checked together.
"""

from generator.events import AnomalySchedule, EXPECTED_COLUMNS, make_event
from observability.rules import (
    ExpectColumnValuesToBeBetween,
    ExpectColumnValuesToNotBeNull,
    default_checkout_suite,
)

SCHED = AnomalySchedule()
SUITE = default_checkout_suite(EXPECTED_COLUMNS)


def test_clean_events_pass():
    for offset in (0, 120, 300, 599):
        assert SCHED.kind(offset) is None
        assert SUITE.is_valid(make_event(offset)), offset


def test_null_tax_burst_is_flagged_not_null():
    lo, hi = SCHED.null_window
    nulls = [make_event(i) for i in range(lo, hi) if make_event(i)["tax_amount"] is None]
    assert nulls, "expected some null-tax records in the window"
    for e in nulls:
        viols = SUITE.validate(e)
        assert any(v.expectation == "expect_column_values_to_not_be_null" and v.column == "tax_amount" for v in viols)
        assert not SUITE.is_valid(e)


def test_schema_drift_is_flagged():
    lo, hi = SCHED.drift_window
    for i in range(lo, hi):
        e = make_event(i)
        viols = SUITE.validate(e)
        assert viols, i
        kinds = {v.expectation for v in viols}
        # drift shows up as a column-set mismatch or a wrong-type value
        assert kinds & {"expect_table_columns_to_match_set", "expect_column_values_to_be_of_type"}


def test_out_of_range_is_flagged_between():
    lo, hi = SCHED.range_window
    for i in range(lo, hi):
        e = make_event(i)
        viols = SUITE.validate(e)
        assert any(v.expectation == "expect_column_values_to_be_between" for v in viols), i


def test_missing_column_is_owned_by_column_rule_not_null_rule():
    # drop_shipping drift removes a column; not_null(tax) must stay silent about it.
    record = {c: 1 for c in EXPECTED_COLUMNS if c != "shipping_amount"}
    record["tax_amount"] = 5.0
    viols = SUITE.validate(record)
    assert any(v.expectation == "expect_table_columns_to_match_set" for v in viols)
    assert not any(v.expectation == "expect_column_values_to_not_be_null" for v in viols)


def test_between_ignores_nonnumeric_values():
    # A stringified price is a type problem, not a range problem.
    exp = ExpectColumnValuesToBeBetween("unit_price", min=0)
    assert exp.check({"unit_price": "49.99"}) is None


def test_not_null_silent_on_missing_column():
    assert ExpectColumnValuesToNotBeNull("tax_amount").check({"other": 1}) is None


def test_whole_cycle_error_rate_matches_schedule():
    # Over one full cycle, the bad fraction should match the anomaly windows:
    # ~half of the null window (75) + all of drift (50) + all of range (25).
    cycle = SCHED.cycle
    bad = sum(0 if SUITE.is_valid(make_event(i)) else 1 for i in range(cycle))
    # drift(50) + range(25) = 75 always-bad, plus ~half of the 150-wide null window
    assert 130 <= bad <= 170, bad


def test_validation_is_deterministic():
    e = make_event(615)  # inside the null window
    assert [str(v) for v in SUITE.validate(e)] == [str(v) for v in SUITE.validate(e)]
