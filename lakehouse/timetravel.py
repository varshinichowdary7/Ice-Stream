"""
Iceberg time-travel + rollback.

Every commit to an Iceberg table (each Flink checkpoint, each append) creates an
immutable **snapshot**. Because the table format keeps the whole snapshot log,
you can:

  * read the table *as of* any past snapshot or timestamp (point-in-time query
    with snapshot isolation — the "exact state before the anomaly"), and
  * **roll back** the table's current pointer to an earlier snapshot, instantly
    undoing later commits without rewriting data.

This is the lakehouse capability the spec's Week 4 calls for. These helpers wrap
pyiceberg so the demo script and tests can list snapshots, query history, and
roll back — all against the real Iceberg REST catalog.
"""

from __future__ import annotations

from datetime import datetime, timezone

from .catalog import events_table, get_catalog


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


def list_snapshots(table_name: str | None = None, catalog=None) -> list[dict]:
    """Snapshot log, oldest first: id, time, operation, and added/total records."""
    catalog = catalog or get_catalog()
    table = catalog.load_table(table_name or events_table())
    out = []
    for s in table.snapshots():
        summary = s.summary
        out.append({
            "snapshot_id": s.snapshot_id,
            "timestamp_ms": s.timestamp_ms,
            "time": _iso(s.timestamp_ms),
            "operation": getattr(summary.operation, "value", str(summary.operation)),
            "added_records": summary.get("added-records"),
            "total_records": summary.get("total-records"),
        })
    return out


def row_count(table_name: str | None = None, snapshot_id: int | None = None, catalog=None) -> int:
    """Row count now, or as of a specific snapshot (point-in-time)."""
    catalog = catalog or get_catalog()
    table = catalog.load_table(table_name or events_table())
    scan = table.scan(snapshot_id=snapshot_id) if snapshot_id is not None else table.scan()
    return scan.to_arrow().num_rows


def snapshot_as_of(timestamp_ms: int, table_name: str | None = None, catalog=None) -> dict | None:
    """The latest snapshot at or before `timestamp_ms` (time-travel by time)."""
    candidates = [s for s in list_snapshots(table_name, catalog) if s["timestamp_ms"] <= timestamp_ms]
    return candidates[-1] if candidates else None


def rollback_to(snapshot_id: int, table_name: str | None = None, catalog=None) -> dict:
    """Roll the table's current pointer back to an earlier snapshot."""
    catalog = catalog or get_catalog()
    table = catalog.load_table(table_name or events_table())
    before = table.current_snapshot().snapshot_id if table.current_snapshot() else None
    table.manage_snapshots().rollback_to_snapshot(snapshot_id).commit()
    table = catalog.load_table(table_name or events_table())
    return {
        "rolled_back_from": before,
        "rolled_back_to": snapshot_id,
        "current_snapshot_id": table.current_snapshot().snapshot_id if table.current_snapshot() else None,
        "current_rows": table.scan().to_arrow().num_rows,
    }
