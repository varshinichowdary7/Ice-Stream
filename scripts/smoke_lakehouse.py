"""
Smoke-test the real Iceberg data path (write + read), independent of Flink.

Writes a handful of clean generated events into checkout.events via pyiceberg —
a real ACID commit of Parquet data files to MinIO plus a catalog snapshot — then
reads them back. Proves the lakehouse works before wiring up Flink.

    python scripts/smoke_lakehouse.py            # writes 20 rows
    python scripts/smoke_lakehouse.py --count 100

Requires the Docker stack up + `python scripts/init_lakehouse.py` already run.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def main(argv=None) -> int:
    import pyarrow as pa

    from generator.events import generate_events
    from lakehouse.catalog import events_table, get_catalog

    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=20)
    args = ap.parse_args(argv)

    catalog = get_catalog()
    table = catalog.load_table(events_table())

    # Indices 0..599 are clean under the default anomaly schedule.
    events = list(generate_events(args.count, seed=42, start_index=0))
    for e in events:
        e["event_time"] = datetime.fromisoformat(e["event_time"])
    table.append(pa.Table.from_pylist(events, schema=table.schema().as_arrow()))

    table = catalog.load_table(events_table())
    rows = table.scan().to_arrow().num_rows
    snapshots = len(list(table.metadata.snapshots))
    print(f"wrote {args.count} rows; table now has {rows} rows across {snapshots} snapshot(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
