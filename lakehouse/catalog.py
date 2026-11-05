"""
Apache Iceberg catalog + table definitions.

The lakehouse is real Iceberg: a REST catalog (running in Docker) over a MinIO
S3 bucket. Flink writes to these tables; pyiceberg reads them (and does the
time-travel in phase 7). This module is the single definition of:

  * how to connect to the catalog (from env), and
  * the schema of the two tables Flink appends to —
      checkout.events      — clean records that passed the rules
      checkout.events_dlq  — quarantined records (raw payload + why)

The `events` schema mirrors the generator's CheckoutEvent contract column-for-
column; tests/test_lakehouse_schema.py enforces that parity so the lakehouse and
the stream can never silently drift apart.
"""

from __future__ import annotations

import os

from pyiceberg.catalog import load_catalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import DoubleType, LongType, NestedField, StringType, TimestamptzType


def _load_env() -> None:
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except Exception:
        pass


def namespace() -> str:
    return os.getenv("ICEBERG_NAMESPACE", "checkout")


def events_table() -> str:
    return f"{namespace()}.events"


def dlq_table() -> str:
    return f"{namespace()}.events_dlq"


def catalog_properties() -> dict:
    """REST catalog + MinIO (S3) connection properties, from env."""
    _load_env()
    return {
        "type": "rest",
        "uri": os.getenv("ICEBERG_REST_URI", "http://localhost:8181"),
        "warehouse": os.getenv("ICEBERG_WAREHOUSE", "s3://warehouse/"),
        "s3.endpoint": os.getenv("S3_ENDPOINT", "http://localhost:9000"),
        "s3.access-key-id": os.getenv("AWS_ACCESS_KEY_ID", "admin"),
        "s3.secret-access-key": os.getenv("AWS_SECRET_ACCESS_KEY", "password"),
        "s3.region": os.getenv("AWS_REGION", "us-east-1"),
        "s3.path-style-access": "true",   # required for MinIO
    }


def get_catalog():
    """Load the live Iceberg REST catalog (needs the Docker stack running)."""
    return load_catalog("icestream", **catalog_properties())


# ── Table schemas ────────────────────────────────────────────────────────────
# Clean checkout events — one column per field of the generator's contract.
EVENTS_SCHEMA = Schema(
    NestedField(1, "event_id", StringType(), required=True),
    NestedField(2, "event_time", TimestamptzType(), required=False),
    NestedField(3, "order_id", StringType(), required=False),
    NestedField(4, "customer_id", StringType(), required=False),
    NestedField(5, "product_id", StringType(), required=False),
    NestedField(6, "category", StringType(), required=False),
    NestedField(7, "quantity", LongType(), required=False),
    NestedField(8, "unit_price", DoubleType(), required=False),
    NestedField(9, "subtotal", DoubleType(), required=False),
    NestedField(10, "tax_amount", DoubleType(), required=False),
    NestedField(11, "shipping_amount", DoubleType(), required=False),
    NestedField(12, "total_amount", DoubleType(), required=False),
    NestedField(13, "currency", StringType(), required=False),
    NestedField(14, "payment_method", StringType(), required=False),
    NestedField(15, "country", StringType(), required=False),
    NestedField(16, "status", StringType(), required=False),
)

# Partition the main table by day so time-travel / pruning work naturally.
EVENTS_PARTITION = PartitionSpec(
    PartitionField(source_id=2, field_id=1000, transform=DayTransform(), name="event_day")
)

# Dead-letter table — quarantined records are kept as their raw payload plus the
# reason, so malformed / schema-drifted records can be stored without coercion.
DLQ_SCHEMA = Schema(
    NestedField(1, "ingest_time", TimestamptzType(), required=False),
    NestedField(2, "event_id", StringType(), required=False),
    NestedField(3, "raw_payload", StringType(), required=False),
    NestedField(4, "violations", StringType(), required=False),
)


def create_tables(catalog=None):
    """Create the namespace + both tables if they do not already exist."""
    catalog = catalog or get_catalog()
    catalog.create_namespace_if_not_exists(namespace())
    catalog.create_table_if_not_exists(events_table(), schema=EVENTS_SCHEMA, partition_spec=EVENTS_PARTITION)
    catalog.create_table_if_not_exists(dlq_table(), schema=DLQ_SCHEMA)
    return catalog
