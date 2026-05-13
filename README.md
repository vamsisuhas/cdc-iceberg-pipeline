# CDC → Kafka → Iceberg Pipeline

A working demo of a change-data-capture (CDC) pipeline that streams row-level changes from PostgreSQL into Apache Iceberg tables on object storage — the same pattern used in production data platforms at companies like Apple, Netflix, and Airbnb.

```
                          ┌──────────────────┐
   ┌────────────┐         │                  │         ┌─────────────────┐
   │            │  WAL    │     Debezium     │  Kafka  │     Python      │
   │  Postgres  │ ──────▶ │      Server      │ ──────▶ │     Consumer    │
   │            │         │  (logical decode)│         │   (PyIceberg)   │
   └────────────┘         │                  │         └────────┬────────┘
                          └──────────────────┘                  │
                                                                ▼
                                            ┌───────────────────────────────────┐
                                            │   Apache Iceberg tables on MinIO  │
                                            │  (S3-compatible object storage)   │
                                            └───────────────────────────────────┘
                                                                │
                                                                ▼
                                                       SQL via DuckDB / Spark
```

## Why this pipeline

Most production analytics stacks today separate the **transactional** database (where the application writes) from the **analytical** store (where queries run over historical data). The pipeline that moves data between them — Change Data Capture — has to be:

- **Durable** — every committed change must reach the analytical store, even through crashes
- **Ordered** — changes per row must arrive in commit order so the analytical store can apply them deterministically
- **Schema-aware** — the source schema evolves, and the pipeline must propagate column adds/drops without losing data
- **Replayable** — you can rebuild the analytical store from the log if something goes wrong

This demo implements all four properties end-to-end on a developer laptop, using the same tooling production systems use:

| Property      | How it's achieved                                                                           |
|---------------|---------------------------------------------------------------------------------------------|
| Durable       | Postgres logical replication + Kafka durable log + Iceberg manifest commits                |
| Ordered       | Single partition per source table + Debezium `outbox` ordering                              |
| Schema-aware  | Debezium emits schema with every change event; consumer evolves the Iceberg schema         |
| Replayable    | Iceberg time-travel queries + Kafka offset replay                                           |

## Stack

| Component           | What it does                                                              |
|---------------------|---------------------------------------------------------------------------|
| **PostgreSQL 16**   | Source database with `wal_level=logical` enabled                          |
| **Debezium Server** | Reads Postgres WAL via `pgoutput` plugin, emits change events to Kafka    |
| **Redpanda**        | Kafka-compatible broker (lighter than Apache Kafka for local development) |
| **Apache Iceberg**  | Table format on top of object storage; supports schema evolution + ACID   |
| **PyIceberg**       | Python client used by the consumer to write Iceberg snapshots             |
| **MinIO**           | S3-compatible object storage used as the Iceberg warehouse                |
| **DuckDB**          | Query engine for verifying data landed in Iceberg                         |

## Quick start

Prerequisites: Docker, Docker Compose, Python 3.11+.

```bash
# 1. Start the full pipeline
docker-compose up -d

# 2. Seed the source database with some rows
python demo/seed.py

# 3. Watch changes flow through (this runs the consumer in the foreground)
docker-compose logs -f consumer

# 4. Query the Iceberg table
python demo/query.py
```

You should see rows inserted in step 2 appear in the Iceberg query output within a few seconds.

## What's in the repo

```
cdc-iceberg-pipeline/
├── docker-compose.yml           # Postgres + Debezium + Redpanda + MinIO + consumer
├── docker/
│   ├── postgres/init.sql        # Creates the source table with logical replication
│   └── debezium/                # Debezium Server connector config
│       └── application.properties
├── consumer/
│   ├── consumer.py              # Kafka → Iceberg consumer (PyIceberg)
│   ├── requirements.txt
│   └── Dockerfile
├── demo/
│   ├── seed.py                  # Inserts/updates/deletes rows in Postgres
│   └── query.py                 # Queries the Iceberg table via DuckDB
├── tests/
│   └── test_consumer.py         # Unit tests for the consumer's event-handling logic
├── .github/workflows/ci.yml     # Runs the tests on every push
└── README.md
```

## Schema evolution demo

After running the basic demo, add a column to the source table:

```bash
docker exec -it $(docker ps -qf name=postgres) psql -U demo -d demo \
  -c "ALTER TABLE fleet_events ADD COLUMN region TEXT DEFAULT 'us-west';"
python demo/seed.py --with-region
python demo/query.py
```

The consumer detects the new column, evolves the Iceberg table's schema, and the query shows old rows with `NULL` in the new column alongside new rows with values — without any pipeline downtime.

## Time-travel demo

Iceberg snapshots every commit. You can query the table at a previous point in time:

```bash
python demo/query.py --as-of "$(date -u -v-1M '+%Y-%m-%dT%H:%M:%SZ')"
```

This returns the table state as of one minute ago — useful for debugging "what changed since deploy" or rebuilding state after a bad write.

## Production deltas

This repo is a **scaled-down demo**, not a copy of a production system. The main simplifications:

- Single-broker Redpanda (production runs 3+ broker replicas)
- Single consumer instance (production scales horizontally via consumer groups)
- Local MinIO instead of real S3/GCS (the Iceberg interface is identical)
- No schema registry (production uses Apicurio or Confluent SR to centralize schemas)
- No DLQ or alerting (production routes consumer failures to a dead-letter topic)

The architecture and operational properties are the same; the differences are in operator-grade hardening.

## License

MIT.
