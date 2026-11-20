"""
Iceberg time-travel + rollback (Phase 7) — integration test.

Needs the Docker lakehouse running (Iceberg REST + MinIO); it is skipped
automatically when the catalog is unreachable, so the unit suite stays green
without Docker. It works on a dedicated demo table so it never touches the
pipeline's real tables.
"""

from datetime import datetime

import pyarrow as pa
import pytest

from generator.events import generate_events
from lakehouse.catalog import EVENTS_SCHEMA, namespace
from lakehouse.timetravel import list_snapshots, rollback_to, row_count, snapshot_as_of

DEMO = f"{namespace()}.tt_demo"


@pytest.fixture(scope="module")
def catalog():
    try:
        from lakehouse.catalog import get_catalog

        cat = get_catalog()
        cat.list_namespaces()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"Iceberg catalog not reachable: {exc}")

    cat.create_namespace_if_not_exists(namespace())
    try:
        cat.drop_table(DEMO)
    except Exception:
        pass
    cat.create_table(DEMO, schema=EVENTS_SCHEMA)  # unpartitioned demo table
    yield cat
    try:
        cat.drop_table(DEMO)
    except Exception:
        pass


def _append(cat, n, start):
    table = cat.load_table(DEMO)
    events = list(generate_events(n, seed=42, start_index=start))
    for e in events:
        e["event_time"] = datetime.fromisoformat(e["event_time"])
    table.append(pa.Table.from_pylist(events, schema=table.schema().as_arrow()))


def test_time_travel_and_rollback(catalog):
    _append(catalog, 20, 0)      # snapshot 1 -> 20 rows
    _append(catalog, 30, 100)    # snapshot 2 -> 50 rows

    snaps = list_snapshots(DEMO)
    assert len(snaps) >= 2
    first, last = snaps[0], snaps[-1]

    # Current state and point-in-time (snapshot isolation).
    assert row_count(DEMO) == 50
    assert row_count(DEMO, first["snapshot_id"]) == 20
    assert row_count(DEMO, last["snapshot_id"]) == 50

    # Time-travel by timestamp selects the right snapshot.
    assert snapshot_as_of(first["timestamp_ms"], DEMO)["snapshot_id"] == first["snapshot_id"]

    # Rolling back to snapshot 1 undoes the second commit.
    result = rollback_to(first["snapshot_id"], DEMO)
    assert result["current_rows"] == 20
    assert row_count(DEMO) == 20
