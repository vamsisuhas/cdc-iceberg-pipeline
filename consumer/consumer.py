"""
Kafka → Iceberg consumer.

Reads Debezium change events from a Kafka topic and writes them to an Apache
Iceberg table backed by S3-compatible object storage (MinIO in the local demo).

The consumer translates Debezium's envelope schema into Iceberg's append-mode
writes. Updates and deletes are stored as separate rows with an `_op` column so
downstream queries can either treat the table as an append log or roll it up
into a current-state view with a window function.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import time
from dataclasses import dataclass
from typing import Iterable

import pyarrow as pa
from confluent_kafka import Consumer, KafkaError, TopicPartition
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.types import (
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("consumer")


KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "cdc.public.fleet_events")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "minioadmin")
WAREHOUSE = os.environ.get("WAREHOUSE", "s3://warehouse")

TABLE_NAMESPACE = "cdc"
TABLE_NAME = "fleet_events"

# Iceberg schema. _op records the change type (c=create, u=update, d=delete, r=read-snapshot)
# so the downstream query layer can choose to either treat the table as an append log
# or materialize the current state.
ICEBERG_SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "robot_id", StringType(), required=True),
    NestedField(3, "event_type", StringType(), required=True),
    NestedField(4, "payload", StringType(), required=True),
    NestedField(5, "created_at", TimestamptzType(), required=False),
    NestedField(6, "_op", StringType(), required=True),
    NestedField(7, "_ts_ms", LongType(), required=True),
)


@dataclass
class ChangeEvent:
    """Normalized representation of a Debezium change event."""

    op: str
    ts_ms: int
    id: int
    robot_id: str
    event_type: str
    payload: str
    created_at: int | None  # microseconds since epoch (Iceberg timestamptz)

    @staticmethod
    def from_debezium(value: dict) -> "ChangeEvent | None":
        """Parse a Debezium envelope into a ChangeEvent.

        Returns None for tombstone records (Debezium emits them after deletes).
        """
        if value is None:
            return None

        payload = value.get("payload") or value
        op = payload.get("op")
        if op is None:
            return None

        # Deletes carry data in "before"; everything else in "after".
        row = payload.get("after") if op != "d" else payload.get("before")
        if row is None:
            return None

        return ChangeEvent(
            op=op,
            ts_ms=int(payload.get("ts_ms") or time.time() * 1000),
            id=int(row["id"]),
            robot_id=str(row["robot_id"]),
            event_type=str(row["event_type"]),
            payload=json.dumps(row.get("payload")) if row.get("payload") is not None else "",
            created_at=row.get("created_at"),
        )


def build_catalog():
    """Build a PyIceberg catalog pointed at the local MinIO warehouse.

    Uses an in-memory SQL catalog backed by SQLite for the demo; production
    deployments typically use AWS Glue, Hive Metastore, or a REST catalog.
    """
    return load_catalog(
        "local",
        **{
            "type": "sql",
            "uri": "sqlite:////tmp/iceberg_catalog.db",
            "warehouse": WAREHOUSE,
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": S3_ACCESS_KEY,
            "s3.secret-access-key": S3_SECRET_KEY,
            "s3.path-style-access": "true",
        },
    )


def ensure_table(catalog):
    """Idempotently create the Iceberg table if it doesn't exist."""
    full_name = f"{TABLE_NAMESPACE}.{TABLE_NAME}"
    try:
        catalog.create_namespace(TABLE_NAMESPACE)
        log.info("created namespace %s", TABLE_NAMESPACE)
    except Exception:
        pass

    try:
        table = catalog.load_table(full_name)
        log.info("loaded existing table %s", full_name)
        return table
    except NoSuchTableError:
        log.info("creating table %s", full_name)
        return catalog.create_table(identifier=full_name, schema=ICEBERG_SCHEMA)


def events_to_arrow(events: Iterable[ChangeEvent]) -> pa.Table:
    """Convert a batch of ChangeEvents into a PyArrow table matching the Iceberg schema."""
    rows = list(events)
    return pa.table(
        {
            "id": pa.array([e.id for e in rows], type=pa.int64()),
            "robot_id": pa.array([e.robot_id for e in rows], type=pa.string()),
            "event_type": pa.array([e.event_type for e in rows], type=pa.string()),
            "payload": pa.array([e.payload for e in rows], type=pa.string()),
            "created_at": pa.array(
                [e.created_at for e in rows],
                # Debezium emits microseconds since epoch with timezone info
                type=pa.timestamp("us", tz="UTC"),
            ),
            "_op": pa.array([e.op for e in rows], type=pa.string()),
            "_ts_ms": pa.array([e.ts_ms for e in rows], type=pa.int64()),
        }
    )


class GracefulExit:
    """Track SIGINT/SIGTERM so we commit the current batch before stopping."""

    def __init__(self):
        self.should_exit = False
        signal.signal(signal.SIGINT, self._on_signal)
        signal.signal(signal.SIGTERM, self._on_signal)

    def _on_signal(self, *_args):
        log.info("received shutdown signal, flushing batch before exit")
        self.should_exit = True


def run(batch_size: int = 50, batch_timeout_s: float = 5.0) -> None:
    """Main consumer loop. Batches events, writes to Iceberg, commits offsets."""
    catalog = build_catalog()
    table = ensure_table(catalog)

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": "cdc-iceberg-consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([KAFKA_TOPIC])
    log.info("subscribed to %s on %s", KAFKA_TOPIC, KAFKA_BOOTSTRAP)

    exit_flag = GracefulExit()
    batch: list[ChangeEvent] = []
    batch_started = time.time()

    while not exit_flag.should_exit:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            if batch and time.time() - batch_started >= batch_timeout_s:
                _commit_batch(table, consumer, batch)
                batch = []
                batch_started = time.time()
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            log.error("kafka error: %s", msg.error())
            continue

        try:
            value = json.loads(msg.value()) if msg.value() else None
        except json.JSONDecodeError as e:
            log.warning("skipping malformed message at offset %d: %s", msg.offset(), e)
            continue

        event = ChangeEvent.from_debezium(value)
        if event is None:
            continue

        batch.append(event)
        if len(batch) >= batch_size:
            _commit_batch(table, consumer, batch)
            batch = []
            batch_started = time.time()

    if batch:
        _commit_batch(table, consumer, batch)
    consumer.close()


def _commit_batch(table, consumer, batch: list[ChangeEvent]) -> None:
    """Atomically write the batch to Iceberg, then commit Kafka offsets."""
    arrow_table = events_to_arrow(batch)
    table.append(arrow_table)
    log.info("wrote %d events to iceberg snapshot", len(batch))
    consumer.commit(asynchronous=False)


if __name__ == "__main__":
    try:
        run()
    except Exception:
        log.exception("consumer crashed")
        sys.exit(1)
