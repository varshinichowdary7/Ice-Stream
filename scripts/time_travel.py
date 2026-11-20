"""
Iceberg time-travel demo / tool.

    python scripts/time_travel.py                 # list snapshots + point-in-time counts
    python scripts/time_travel.py --table checkout.events_dlq
    python scripts/time_travel.py --rollback <snapshot_id>

Each Flink checkpoint (or append) is a snapshot; this shows the table's history
and lets you query any past state or roll the table back to it.
Requires the Docker stack up (Iceberg REST + MinIO).
"""

from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def main(argv=None) -> int:
    from lakehouse.catalog import events_table
    from lakehouse.timetravel import list_snapshots, rollback_to, row_count

    ap = argparse.ArgumentParser()
    ap.add_argument("--table", default=None, help="table name (default: checkout.events)")
    ap.add_argument("--rollback", type=int, default=None, metavar="SNAPSHOT_ID")
    args = ap.parse_args(argv)
    table = args.table or events_table()

    if args.rollback is not None:
        result = rollback_to(args.rollback, table)
        print(f"rolled back {table}: {result['rolled_back_from']} -> {result['rolled_back_to']}")
        print(f"current rows now: {result['current_rows']}")
        return 0

    snaps = list_snapshots(table)
    print(f"{table}: {len(snaps)} snapshot(s)\n")
    print(f"{'#':>3}  {'snapshot_id':>20}  {'time (UTC)':<26}  {'op':<8}  added  total")
    for i, s in enumerate(snaps):
        print(
            f"{i:>3}  {s['snapshot_id']:>20}  {s['time']:<26}  {s['operation']:<8}  "
            f"{str(s['added_records'] or '-'):>5}  {str(s['total_records'] or '-'):>5}"
        )

    if len(snaps) >= 2:
        first, last = snaps[0], snaps[-1]
        print("\npoint-in-time query (snapshot isolation):")
        print(f"  as of first snapshot ({first['snapshot_id']}): {row_count(table, first['snapshot_id'])} rows")
        print(f"  as of latest snapshot ({last['snapshot_id']}): {row_count(table, last['snapshot_id'])} rows")
        print(f"\nto undo later commits:  python scripts/time_travel.py --rollback {first['snapshot_id']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
