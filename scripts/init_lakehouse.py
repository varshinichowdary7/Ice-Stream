"""
Create the Iceberg namespace + tables (idempotent).

    python scripts/init_lakehouse.py

Requires the Docker stack up (Iceberg REST on :8181, MinIO on :9000).
"""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def main() -> int:
    from lakehouse.catalog import create_tables, dlq_table, events_table

    create_tables()
    print(f"ready: {events_table()}  +  {dlq_table()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
