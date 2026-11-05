"""
Lakehouse schema parity (Phase 2).

The Iceberg `events` table is where clean records land, so its columns must match
the stream's contract exactly — otherwise Flink would be writing into a table
shaped differently from the data. These tests pin that parity (and the DLQ shape
and partitioning) without needing the Docker stack running.
"""

from pyiceberg.transforms import DayTransform
from pyiceberg.types import DoubleType, StringType, TimestamptzType

from generator.events import EXPECTED_COLUMNS
from lakehouse.catalog import DLQ_SCHEMA, EVENTS_PARTITION, EVENTS_SCHEMA


def test_events_table_matches_event_contract():
    cols = tuple(f.name for f in EVENTS_SCHEMA.fields)
    assert cols == EXPECTED_COLUMNS


def test_tax_amount_is_nullable():
    tax = EVENTS_SCHEMA.find_field("tax_amount")
    assert tax.required is False
    assert isinstance(tax.field_type, DoubleType)


def test_event_id_is_required():
    assert EVENTS_SCHEMA.find_field("event_id").required is True


def test_events_partitioned_by_day_of_event_time():
    assert len(EVENTS_PARTITION.fields) == 1
    pf = EVENTS_PARTITION.fields[0]
    assert isinstance(pf.transform, DayTransform)
    # source_id 2 is event_time in EVENTS_SCHEMA
    assert EVENTS_SCHEMA.find_field(pf.source_id).name == "event_time"


def test_dlq_keeps_raw_payload_and_reason():
    cols = {f.name for f in DLQ_SCHEMA.fields}
    assert {"raw_payload", "violations", "ingest_time", "event_id"} <= cols
    assert isinstance(DLQ_SCHEMA.find_field("raw_payload").field_type, StringType)
    assert isinstance(DLQ_SCHEMA.find_field("ingest_time").field_type, TimestamptzType)
