import pytest
from google.transit import gtfs_realtime_pb2

from sacrt_monitor.db import connect, init_db
from sacrt_monitor.storage import record_failure, store_vehicles


@pytest.fixture
def conn():
    c = connect(":memory:")
    init_db(c)
    yield c
    c.close()


def make_message(header_ts, vehicles):
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    msg.header.timestamp = header_ts
    for i, v in enumerate(vehicles, start=1):
        e = msg.entity.add()
        e.id = str(i)
        e.vehicle.vehicle.id = v["id"]
        e.vehicle.position.latitude = 38.5
        e.vehicle.position.longitude = -121.4
        if "bearing" in v:
            e.vehicle.position.bearing = v["bearing"]
        if "speed" in v:
            e.vehicle.position.speed = v["speed"]
        if "trip_id" in v:
            e.vehicle.trip.trip_id = v["trip_id"]
            e.vehicle.trip.route_id = v["route_id"]
        if "ts" in v:
            e.vehicle.timestamp = v["ts"]
    return msg


def test_store_vehicles_writes_snapshot_rows_and_fetch(conn):
    msg = make_message(1795931115, [{"id": "1583", "ts": 1795931100},
                                    {"id": "2232", "ts": 1795931110}])
    assert store_vehicles(conn, msg, 1795931120, 140, 2622) is True

    snap = conn.execute(
        "SELECT feed, header_timestamp, first_collected_at, entity_count "
        "FROM snapshots").fetchall()
    assert snap == [("vehicles", 1795931115, 1795931120, 2)]
    assert conn.execute(
        "SELECT COUNT(*) FROM vehicle_positions").fetchone()[0] == 2
    fetch = conn.execute(
        "SELECT ok, latency_ms, payload_bytes, header_timestamp "
        "FROM fetches").fetchall()
    assert fetch == [(1, 140, 2622, 1795931115)]


def test_missing_fields_are_null_but_real_zeros_are_kept(conn):
    msg = make_message(1795931115, [
        {"id": "1583", "ts": 1795931100},  # no trip, bearing, or speed sent
        {"id": "2232", "ts": 1795931110, "bearing": 0, "speed": 0,
         "trip_id": "1285500", "route_id": "026"},
    ])
    store_vehicles(conn, msg, 1795931120, 140, 2622)

    rows = conn.execute(
        "SELECT vehicle_id, trip_id, route_id, bearing, speed, "
        "vehicle_timestamp FROM vehicle_positions "
        "ORDER BY vehicle_id").fetchall()
    assert rows[0] == ("1583", None, None, None, None, 1795931100)
    assert rows[1] == ("2232", "1285500", "026", 0.0, 0.0, 1795931110)


def test_same_feed_version_is_stored_once_but_both_fetches_logged(conn):
    msg = make_message(1795931115, [{"id": "1583", "ts": 1795931100}])
    assert store_vehicles(conn, msg, 1795931120, 140, 2622) is True
    assert store_vehicles(conn, msg, 1795931135, 130, 2622) is False

    assert conn.execute(
        "SELECT COUNT(*) FROM snapshots").fetchone()[0] == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM vehicle_positions").fetchone()[0] == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM fetches WHERE ok = 1").fetchone()[0] == 2


def test_record_failure_logs_error(conn):
    record_failure(conn, "trips", 1795931120, "ConnectTimeout", 15000)
    row = conn.execute(
        "SELECT feed, ok, error, latency_ms, snapshot_id FROM fetches"
    ).fetchone()
    assert row == ("trips", 0, "ConnectTimeout", 15000, None)
