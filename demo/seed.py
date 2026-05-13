"""
Seed script. Inserts, updates, and deletes rows in fleet_events so the CDC
pipeline has data to process.
"""

from __future__ import annotations

import argparse
import json
import random
import time

import psycopg2


ROBOT_IDS = [f"robot-{i:03d}" for i in range(20)]
EVENT_TYPES = ["mission_started", "mission_completed", "battery_low", "obstacle_detected"]


def connect():
    return psycopg2.connect(
        host="localhost",
        port=5432,
        user="demo",
        password="demo",
        dbname="demo",
    )


def seed(n_inserts: int, with_region: bool) -> None:
    conn = connect()
    conn.autocommit = True
    cur = conn.cursor()

    cols = "(robot_id, event_type, payload"
    placeholders = "(%s, %s, %s"
    if with_region:
        cols += ", region"
        placeholders += ", %s"
    cols += ")"
    placeholders += ")"

    print(f"inserting {n_inserts} rows...")
    for _ in range(n_inserts):
        robot = random.choice(ROBOT_IDS)
        event = random.choice(EVENT_TYPES)
        payload = json.dumps(
            {
                "battery_pct": random.randint(5, 100),
                "lat": round(random.uniform(37.4, 37.5), 4),
                "lon": round(random.uniform(-122.2, -122.1), 4),
            }
        )
        params = [robot, event, payload]
        if with_region:
            params.append(random.choice(["us-west", "us-east", "eu-central"]))
        cur.execute(f"INSERT INTO fleet_events {cols} VALUES {placeholders}", params)
        time.sleep(0.05)

    print("updating a few rows...")
    cur.execute(
        "UPDATE fleet_events SET event_type = 'mission_completed' "
        "WHERE event_type = 'mission_started' AND random() < 0.5"
    )

    print("deleting a few rows...")
    cur.execute("DELETE FROM fleet_events WHERE random() < 0.05")

    cur.close()
    conn.close()
    print("seeded.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=50, help="number of rows to insert")
    parser.add_argument(
        "--with-region",
        action="store_true",
        help="set if you've added the region column (used in the schema-evolution demo)",
    )
    args = parser.parse_args()
    seed(args.n, args.with_region)
