"""Writing decoded feed data to SQLite."""
import sqlite3
import zlib

# Upcoming stops kept per trip in stop_predictions. The full payload is always
# archived in raw_payloads, so this can be raised later and the table rebuilt.
MAX_STOPS_PER_TRIP = 10


def _optional(message, field):
    """Return a protobuf field's value, or None if the feed didn't send it."""
    return getattr(message, field) if message.HasField(field) else None


def _event_time(stop_time_update, event):
    """Predicted time of an 'arrival' or 'departure' event, or None."""
    if not stop_time_update.HasField(event):
        return None
    return _optional(getattr(stop_time_update, event), "time")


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


def _write_vehicles(conn, snapshot_id, message) -> None:
    rows = [_vehicle_row(snapshot_id, e) for e in message.entity
            if e.HasField("vehicle")]
    conn.executemany(
        "INSERT INTO vehicle_positions (snapshot_id, vehicle_id, trip_id, "
        "route_id, latitude, longitude, bearing, speed, vehicle_timestamp) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [r for r in rows if r is not None],
    )


def _write_trips(conn, snapshot_id, message) -> None:
    for entity in message.entity:
        if not entity.HasField("trip_update"):
            continue
        tu = entity.trip_update
        cur = conn.execute(
            "INSERT INTO trip_updates (snapshot_id, trip_id, route_id, "
            "vehicle_id, update_timestamp, stops_in_update) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (snapshot_id, tu.trip.trip_id or None, tu.trip.route_id or None,
             tu.vehicle.id or None, _optional(tu, "timestamp"),
             len(tu.stop_time_update)),
        )
        # The feed lists stops in route order, so the first N are the next N.
        conn.executemany(
            "INSERT INTO stop_predictions (trip_update_id, stop_sequence, "
            "stop_id, arrival_time, departure_time, schedule_relationship) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            [
                (cur.lastrowid, _optional(stu, "stop_sequence"),
                 stu.stop_id or None, _event_time(stu, "arrival"),
                 _event_time(stu, "departure"),
                 _optional(stu, "schedule_relationship"))
                for stu in tu.stop_time_update[:MAX_STOPS_PER_TRIP]
            ],
        )


def _write_nothing(conn, snapshot_id, message) -> None:
    """Alerts: the snapshot and raw archive are kept; parsing comes later."""


def _store_feed(conn, feed, message, collected_at, latency_ms, payload,
                write_rows) -> bool:
    """Store one fetch. Returns True if it was a new feed version."""
    header_ts = message.header.timestamp
    existing = conn.execute(
        "SELECT id FROM snapshots WHERE feed = ? AND header_timestamp = ?",
        (feed, header_ts),
    ).fetchone()
    is_new = existing is None

    with conn:  # one transaction: all of it is saved, or none of it
        if is_new:
            cur = conn.execute(
                "INSERT INTO snapshots (feed, header_timestamp, "
                "first_collected_at, entity_count) VALUES (?, ?, ?, ?)",
                (feed, header_ts, collected_at, len(message.entity)),
            )
            snapshot_id = cur.lastrowid
            conn.execute(
                "INSERT INTO raw_payloads (snapshot_id, payload, raw_bytes) "
                "VALUES (?, ?, ?)",
                (snapshot_id, zlib.compress(payload), len(payload)),
            )
            write_rows(conn, snapshot_id, message)
        else:
            snapshot_id = existing[0]

        conn.execute(
            "INSERT INTO fetches (feed, collected_at, ok, latency_ms, "
            "payload_bytes, header_timestamp, snapshot_id) "
            "VALUES (?, ?, 1, ?, ?, ?, ?)",
            (feed, collected_at, latency_ms, len(payload), header_ts,
             snapshot_id),
        )
    return is_new


def store_vehicles(conn, message, collected_at, latency_ms, payload) -> bool:
    return _store_feed(conn, "vehicles", message, collected_at, latency_ms,
                       payload, _write_vehicles)


def store_trips(conn, message, collected_at, latency_ms, payload) -> bool:
    return _store_feed(conn, "trips", message, collected_at, latency_ms,
                       payload, _write_trips)


def store_alerts(conn, message, collected_at, latency_ms, payload) -> bool:
    return _store_feed(conn, "alerts", message, collected_at, latency_ms,
                       payload, _write_nothing)


def start_run(conn, started_at, interval, feeds) -> int:
    """Record that a collector process started. Returns its run ID."""
    with conn:
        cur = conn.execute(
            "INSERT INTO collector_runs (started_at, last_heartbeat_at, "
            "interval_s, feeds) VALUES (?, ?, ?, ?)",
            (started_at, started_at, interval, ",".join(feeds)),
        )
    return cur.lastrowid


def heartbeat(conn, run_id, now) -> None:
    """Record that the collector is still alive."""
    with conn:
        conn.execute(
            "UPDATE collector_runs SET last_heartbeat_at = ? WHERE id = ?",
            (now, run_id),
        )


def end_run(conn, run_id, ended_at, reason) -> None:
    """Record a clean shutdown."""
    with conn:
        conn.execute(
            "UPDATE collector_runs SET ended_at = ?, end_reason = ?, "
            "last_heartbeat_at = ? WHERE id = ?",
            (ended_at, reason, ended_at, run_id),
        )
