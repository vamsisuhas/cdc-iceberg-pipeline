"""
Unit tests for the consumer's Debezium-envelope parsing logic.

These tests don't require Kafka, Postgres, or MinIO — they exercise the pure
parsing/transformation code that converts CDC envelopes into Iceberg rows.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

# Allow tests to import from ../consumer
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "consumer"))

from consumer import ChangeEvent, events_to_arrow  # noqa: E402


def make_envelope(op: str, before: dict | None, after: dict | None, ts_ms: int = 1_700_000_000_000):
    return {
        "payload": {
            "op": op,
            "ts_ms": ts_ms,
            "before": before,
            "after": after,
        }
    }


def sample_row(id_: int = 1) -> dict:
    return {
        "id": id_,
        "robot_id": "robot-001",
        "event_type": "mission_started",
        "payload": {"battery_pct": 80, "lat": 37.45, "lon": -122.15},
        "created_at": 1_700_000_000_000_000,
    }


def test_parse_insert_event():
    envelope = make_envelope("c", before=None, after=sample_row())
    event = ChangeEvent.from_debezium(envelope)
    assert event is not None
    assert event.op == "c"
    assert event.id == 1
    assert event.robot_id == "robot-001"
    assert json.loads(event.payload)["battery_pct"] == 80


def test_parse_update_event():
    envelope = make_envelope("u", before=sample_row(), after=sample_row(id_=1))
    event = ChangeEvent.from_debezium(envelope)
    assert event is not None
    assert event.op == "u"


def test_parse_delete_event_uses_before():
    envelope = make_envelope("d", before=sample_row(id_=42), after=None)
    event = ChangeEvent.from_debezium(envelope)
    assert event is not None
    assert event.op == "d"
    assert event.id == 42  # delete must surface the deleted row's PK


def test_skips_tombstones():
    # Debezium emits a value=None tombstone right after a delete.
    assert ChangeEvent.from_debezium(None) is None


def test_skips_envelope_without_op():
    assert ChangeEvent.from_debezium({"payload": {}}) is None


def test_arrow_conversion_preserves_count():
    events = [
        ChangeEvent.from_debezium(make_envelope("c", None, sample_row(id_=i)))
        for i in range(10)
    ]
    table = events_to_arrow(events)
    assert table.num_rows == 10
    assert "_op" in table.column_names
    assert "_ts_ms" in table.column_names


def test_arrow_conversion_handles_null_payload():
    row = sample_row()
    row["payload"] = None
    event = ChangeEvent.from_debezium(make_envelope("c", None, row))
    table = events_to_arrow([event])
    assert table.column("payload")[0].as_py() == ""
