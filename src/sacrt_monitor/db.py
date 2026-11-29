"""SQLite schema and connection helpers."""
import sqlite3
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS snapshots (
    id INTEGER PRIMARY KEY,
    feed TEXT NOT NULL CHECK (feed IN ('vehicles', 'trips', 'alerts')),
    header_timestamp INTEGER NOT NULL,   -- SacRT's feed time (epoch s, UTC)
    first_collected_at INTEGER NOT NULL, -- our clock when we first saw it
    entity_count INTEGER NOT NULL,
    UNIQUE (feed, header_timestamp)
);

CREATE TABLE IF NOT EXISTS fetches (
    id INTEGER PRIMARY KEY,
    feed TEXT NOT NULL CHECK (feed IN ('vehicles', 'trips', 'alerts')),
    collected_at INTEGER NOT NULL,       -- our clock (epoch s, UTC)
    ok INTEGER NOT NULL CHECK (ok IN (0, 1)),
    error TEXT,                          -- exception name when ok = 0
    latency_ms INTEGER,
    payload_bytes INTEGER,
    header_timestamp INTEGER,
    snapshot_id INTEGER REFERENCES snapshots (id)
);
CREATE INDEX IF NOT EXISTS idx_fetches_feed_time
    ON fetches (feed, collected_at);

-- Every distinct feed version, kept as compressed raw bytes so tables can be
-- rebuilt later (e.g. with more stops per trip) without re-collecting.
CREATE TABLE IF NOT EXISTS raw_payloads (
    snapshot_id INTEGER PRIMARY KEY REFERENCES snapshots (id),
    payload BLOB NOT NULL,               -- zlib-compressed protobuf bytes
    raw_bytes INTEGER NOT NULL           -- size before compression
);

CREATE TABLE IF NOT EXISTS vehicle_positions (
    snapshot_id INTEGER NOT NULL REFERENCES snapshots (id),
    vehicle_id TEXT NOT NULL,
    trip_id TEXT,                        -- NULL when no trip assigned
    route_id TEXT,
    latitude REAL,
    longitude REAL,
    bearing REAL,
    speed REAL,
    vehicle_timestamp INTEGER,           -- vehicle's own last GPS report
    PRIMARY KEY (snapshot_id, vehicle_id)
);
CREATE INDEX IF NOT EXISTS idx_vehicle_history
    ON vehicle_positions (vehicle_id, vehicle_timestamp);

CREATE TABLE IF NOT EXISTS trip_updates (
    id INTEGER PRIMARY KEY,
    snapshot_id INTEGER NOT NULL REFERENCES snapshots (id),
    trip_id TEXT,
    route_id TEXT,
    vehicle_id TEXT,
    update_timestamp INTEGER,            -- timestamp on the trip update itself
    stops_in_update INTEGER NOT NULL     -- stops in the feed, before truncation
);
CREATE INDEX IF NOT EXISTS idx_trip_updates_snapshot
    ON trip_updates (snapshot_id);
CREATE INDEX IF NOT EXISTS idx_trip_updates_trip
    ON trip_updates (trip_id, snapshot_id);

CREATE TABLE IF NOT EXISTS stop_predictions (
    trip_update_id INTEGER NOT NULL REFERENCES trip_updates (id),
    stop_sequence INTEGER,
    stop_id TEXT,
    arrival_time INTEGER,                -- predicted, epoch s (NULL if absent)
    departure_time INTEGER,              -- predicted, epoch s (NULL if absent)
    schedule_relationship INTEGER        -- 0 scheduled, 1 skipped, 2 no data
);
CREATE INDEX IF NOT EXISTS idx_stop_predictions_trip
    ON stop_predictions (trip_update_id);
CREATE INDEX IF NOT EXISTS idx_stop_predictions_stop
    ON stop_predictions (stop_id, arrival_time);

-- One row per collector process. A NULL ended_at means it never shut down
-- cleanly; last_heartbeat_at then shows when it was last known alive.
CREATE TABLE IF NOT EXISTS collector_runs (
    id INTEGER PRIMARY KEY,
    started_at INTEGER NOT NULL,         -- our clock (epoch s, UTC)
    last_heartbeat_at INTEGER NOT NULL,  -- updated after every cycle
    ended_at INTEGER,
    end_reason TEXT,                     -- 'finished' or 'interrupted'
    interval_s REAL NOT NULL,
    feeds TEXT NOT NULL
);
"""


def connect(path: str | Path) -> sqlite3.Connection:
    """Open the database with foreign keys and WAL mode enabled."""
    if str(path) != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    """Create all tables if they don't exist."""
    conn.executescript(SCHEMA)
    conn.commit()
