"""Writing decoded feed data to SQLite."""
import sqlite3


def _optional(message, field):
    """Return a protobuf field's value, or None if the feed didn't send it."""
    return getattr(message, field) if message.HasField(field) else None


def record_failure(conn: sqlite3.Connection, feed: str, collected_at: int,
                   error: str, latency_ms: int | None = None) -> None:
    """Log a failed fetch so gaps in collection are explainable."""
    with conn:
        conn.execute(
            "INSERT INTO fetches (feed, collected_at, ok, error, latency_ms) "
            "VALUES (?, ?, 0, ?, ?)",
            (feed, collected_at, error, latency_ms),
        )


def _vehicle_row(snapshot_id: int, entity) -> tuple | None:
    v = entity.vehicle
    if not v.vehicle.id:
        return None  # no usable vehicle ID; entity_count still records it
    pos = v.position if v.HasField("position") else None
    trip = v.trip if v.HasField("trip") else None
    return (
        snapshot_id,
        v.vehicle.id,
        (trip.trip_id or None) if trip else None,
        (trip.route_id or None) if trip else None,
        pos.latitude if pos else None,
        pos.longitude if pos else None,
        _optional(pos, "bearing") if pos else None,
        _optional(pos, "speed") if pos else None,
        _optional(v, "timestamp"),
    )


def store_vehicles(conn: sqlite3.Connection, message, collected_at: int,
                   latency_ms: int, payload_bytes: int) -> bool:
    """Store one vehicles fetch. Returns True if it was a new feed version."""
    header_ts = message.header.timestamp
    existing = conn.execute(
        "SELECT id FROM snapshots "
        "WHERE feed = 'vehicles' AND header_timestamp = ?",
        (header_ts,),
    ).fetchone()
    is_new = existing is None

    with conn:  # one transaction: all of it is saved, or none of it
        if is_new:
            cur = conn.execute(
                "INSERT INTO snapshots (feed, header_timestamp, "
                "first_collected_at, entity_count) "
                "VALUES ('vehicles', ?, ?, ?)",
                (header_ts, collected_at, len(message.entity)),
            )
            snapshot_id = cur.lastrowid
            rows = [_vehicle_row(snapshot_id, e) for e in message.entity
                    if e.HasField("vehicle")]
            conn.executemany(
                "INSERT INTO vehicle_positions (snapshot_id, vehicle_id, "
                "trip_id, route_id, latitude, longitude, bearing, speed, "
                "vehicle_timestamp) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [r for r in rows if r is not None],
            )
        else:
            snapshot_id = existing[0]

        conn.execute(
            "INSERT INTO fetches (feed, collected_at, ok, latency_ms, "
            "payload_bytes, header_timestamp, snapshot_id) "
            "VALUES ('vehicles', ?, 1, ?, ?, ?, ?)",
            (collected_at, latency_ms, payload_bytes, header_ts, snapshot_id),
        )
    return is_new
