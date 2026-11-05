"""
Mock e-commerce checkout telemetry — the stream IceStream monitors.

This is the "high-velocity ingestion" source. It emits checkout events as plain
dicts (what a producer serializes to JSON on the wire), most of them valid, but
on a repeating schedule it **deliberately injects anomalies** — the exact failure
modes the observability pipeline must catch:

  * null_tax      — a burst where ~50% of records have a NULL `tax_amount`
                    (the spec's headline example), i.e. a data-quality dip.
  * schema_drift  — records whose columns/types no longer match the contract
                    (a renamed field, a stringified number, a dropped column).
  * out_of_range  — structurally valid records with impossible values
                    (negative totals, non-positive quantity).

Everything is **deterministic**: each event is a pure function of its index and a
seed, so the same seed replays the identical stream — identical anomalies at
identical offsets. That makes the injected anomalies unit-testable (mirroring how
the warehouse project seeded its Q3 margin dip) and lets a reviewer reproduce an
incident exactly. The anomaly windows are *cyclic* (every `cycle` events), so a
long-running producer keeps tripping and recovering the circuit breaker, which is
what makes the live dashboard interesting to watch.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Iterator, Optional

from pydantic import BaseModel

# Deterministic synthetic clock: events march forward from a fixed epoch so the
# stream (and the Iceberg snapshots it produces) are reproducible for time-travel.
BASE_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)
EVENT_INTERVAL = timedelta(milliseconds=50)

CATEGORIES = ["electronics", "apparel", "home", "beauty", "grocery", "toys", "sports", "books"]
PAYMENT_METHODS = ["card", "paypal", "applepay", "googlepay", "bank_transfer"]
COUNTRIES = ["US", "DE", "FR", "GB", "IN", "JP", "BR", "CA", "AU", "NL"]
CURRENCY_BY_COUNTRY = {
    "US": "USD", "DE": "EUR", "FR": "EUR", "GB": "GBP", "IN": "INR",
    "JP": "JPY", "BR": "BRL", "CA": "CAD", "AU": "AUD", "NL": "EUR",
}
TAX_RATE = 0.08


class CheckoutEvent(BaseModel):
    """The canonical contract. The rules engine validates records against this,
    and valid records are built from it; anomalies are deviations from it."""

    event_id: str
    event_time: str
    order_id: str
    customer_id: str
    product_id: str
    category: str
    quantity: int
    unit_price: float
    subtotal: float
    tax_amount: Optional[float]  # nullable *by contract*, but a NULL burst is still an anomaly
    shipping_amount: float
    total_amount: float
    currency: str
    payment_method: str
    country: str
    status: str


# The column contract downstream consumers and the rules engine expect.
EXPECTED_COLUMNS = tuple(CheckoutEvent.model_fields.keys())


@dataclass(frozen=True)
class AnomalySchedule:
    """When, within each repeating cycle, each anomaly fires (by offset in cycle)."""

    cycle: int = 1000
    null_window: tuple[int, int] = (600, 750)   # ~15% of the cycle
    null_prob: float = 0.5
    drift_window: tuple[int, int] = (800, 850)
    range_window: tuple[int, int] = (900, 925)

    def kind(self, index: int) -> Optional[str]:
        pos = index % self.cycle
        if self.null_window[0] <= pos < self.null_window[1]:
            return "null_tax"
        if self.drift_window[0] <= pos < self.drift_window[1]:
            return "schema_drift"
        if self.range_window[0] <= pos < self.range_window[1]:
            return "out_of_range"
        return None


def _rng(seed: int, index: int) -> random.Random:
    # Per-index RNG so an event depends only on (seed, index) — order-independent
    # and reproducible, so any single offset can be regenerated in a test.
    return random.Random(seed * 1_000_003 + index)


def _apply_schema_drift(event: dict, r: random.Random) -> dict:
    """Break the schema contract — always a column-set or type change."""
    drift = r.choice(["rename_tax", "stringify_price", "drop_shipping", "extra_field"])
    if drift == "rename_tax":
        event["taxAmount"] = event.pop("tax_amount")          # camelCase drift
    elif drift == "stringify_price":
        event["unit_price"] = f"{event['unit_price']:.2f}"    # number sent as string
    elif drift == "drop_shipping":
        event.pop("shipping_amount")                          # missing required column
    else:
        event["promo_code"] = r.choice(["SAVE10", "FREESHIP", "VIP"])  # unexpected column
    return event


def _apply_out_of_range(event: dict, r: random.Random) -> dict:
    """Keep the schema valid but make a value impossible."""
    which = r.choice(["negative_total", "zero_quantity", "negative_price"])
    if which == "negative_total":
        event["total_amount"] = -abs(event["total_amount"])
    elif which == "zero_quantity":
        event["quantity"] = 0
    else:
        event["unit_price"] = -abs(event["unit_price"])
    return event


def make_event(index: int, seed: int = 42, schedule: AnomalySchedule = AnomalySchedule()) -> dict:
    """Build the event at `index` — valid, unless an anomaly window covers it."""
    r = _rng(seed, index)
    quantity = r.randint(1, 5)
    unit_price = round(r.uniform(5.0, 500.0), 2)
    subtotal = round(quantity * unit_price, 2)
    tax_amount = round(subtotal * TAX_RATE, 2)
    shipping_amount = r.choice([0.0, 4.99, 9.99, 14.99])
    total_amount = round(subtotal + tax_amount + shipping_amount, 2)
    country = r.choice(COUNTRIES)

    event = {
        "event_id": f"evt-{index:09d}",
        "event_time": (BASE_TIME + index * EVENT_INTERVAL).isoformat(),
        "order_id": f"ord-{index:08d}",
        "customer_id": f"cust-{r.randint(1, 5000):05d}",
        "product_id": f"prod-{r.randint(1, 800):04d}",
        "category": r.choice(CATEGORIES),
        "quantity": quantity,
        "unit_price": unit_price,
        "subtotal": subtotal,
        "tax_amount": tax_amount,
        "shipping_amount": shipping_amount,
        "total_amount": total_amount,
        "currency": CURRENCY_BY_COUNTRY[country],
        "payment_method": r.choice(PAYMENT_METHODS),
        "country": country,
        "status": "completed",
    }

    kind = schedule.kind(index)
    if kind == "null_tax":
        if r.random() < schedule.null_prob:
            event["tax_amount"] = None
    elif kind == "schema_drift":
        event = _apply_schema_drift(event, r)
    elif kind == "out_of_range":
        event = _apply_out_of_range(event, r)
    return event


def generate_events(
    count: int,
    seed: int = 42,
    start_index: int = 0,
    schedule: AnomalySchedule = AnomalySchedule(),
) -> Iterator[dict]:
    """Yield `count` checkout events starting at `start_index`."""
    for i in range(start_index, start_index + count):
        yield make_event(i, seed=seed, schedule=schedule)
