"""
Query the Iceberg table from the analytical side.

Uses DuckDB's Iceberg extension to read directly from MinIO without any
running query engine — same code would work against AWS S3 in production.
"""

from __future__ import annotations

import argparse

import duckdb


WAREHOUSE = "s3://warehouse"
TABLE = "cdc.fleet_events"


def query(as_of: str | None) -> None:
    conn = duckdb.connect()
    conn.execute("INSTALL iceberg;")
    conn.execute("LOAD iceberg;")
    conn.execute("INSTALL httpfs;")
    conn.execute("LOAD httpfs;")

    conn.execute("SET s3_endpoint='localhost:9000';")
    conn.execute("SET s3_access_key_id='minioadmin';")
    conn.execute("SET s3_secret_access_key='minioadmin';")
    conn.execute("SET s3_use_ssl=false;")
    conn.execute("SET s3_url_style='path';")

    metadata_path = f"{WAREHOUSE}/cdc/fleet_events/metadata/v1.metadata.json"

    base_query = f"""
        SELECT _op, COUNT(*) AS n
        FROM iceberg_scan('{metadata_path}')
        GROUP BY _op
        ORDER BY _op
    """
    print("== change-event counts by operation ==")
    print(conn.execute(base_query).fetchdf())

    print("\n== sample rows ==")
    sample = conn.execute(
        f"""
        SELECT id, robot_id, event_type, _op, _ts_ms
        FROM iceberg_scan('{metadata_path}')
        ORDER BY _ts_ms DESC
        LIMIT 10
        """
    ).fetchdf()
    print(sample)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--as-of",
        help="ISO-8601 timestamp; query the Iceberg snapshot as of this time",
    )
    args = parser.parse_args()
    query(args.as_of)
