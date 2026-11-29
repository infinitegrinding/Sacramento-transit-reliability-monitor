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
