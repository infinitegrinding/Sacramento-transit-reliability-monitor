import zlib

import pytest
from google.transit import gtfs_realtime_pb2

from sacrt_monitor.db import connect, init_db
from sacrt_monitor.storage import (
    MAX_STOPS_PER_TRIP,
    record_failure,
    store_alerts,
    store_trips,
    store_vehicles,
)


@pytest.fixture
def conn():
    c = connect(":memory:")
    init_db(c)
    yield c
    c.close()


def new_message(header_ts):
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    msg.header.timestamp = header_ts
    return msg


def make_message(header_ts, vehicles):
    msg = new_message(header_ts)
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
    payload = msg.SerializeToString()
    assert store_vehicles(conn, msg, 1795931120, 140, payload) is True

    snap = conn.execute(
        "SELECT feed, header_timestamp, first_collected_at, entity_count "
        "FROM snapshots").fetchall()
    assert snap == [("vehicles", 1795931115, 1795931120, 2)]
    assert conn.execute(
        "SELECT COUNT(*) FROM vehicle_positions").fetchone()[0] == 2
    fetch = conn.execute(
        "SELECT ok, latency_ms, payload_bytes, header_timestamp "
        "FROM fetches").fetchall()
    assert fetch == [(1, 140, len(payload), 1795931115)]


def test_missing_fields_are_null_but_real_zeros_are_kept(conn):
    msg = make_message(1795931115, [
        {"id": "1583", "ts": 1795931100},  # no trip, bearing, or speed sent
        {"id": "2232", "ts": 1795931110, "bearing": 0, "speed": 0,
         "trip_id": "1285500", "route_id": "026"},
    ])
    store_vehicles(conn, msg, 1795931120, 140, msg.SerializeToString())

    rows = conn.execute(
        "SELECT vehicle_id, trip_id, route_id, bearing, speed, "
        "vehicle_timestamp FROM vehicle_positions "
        "ORDER BY vehicle_id").fetchall()
    assert rows[0] == ("1583", None, None, None, None, 1795931100)
    assert rows[1] == ("2232", "1285500", "026", 0.0, 0.0, 1795931110)


def test_same_feed_version_is_stored_once_but_both_fetches_logged(conn):
    msg = make_message(1795931115, [{"id": "1583", "ts": 1795931100}])
    payload = msg.SerializeToString()
    assert store_vehicles(conn, msg, 1795931120, 140, payload) is True
    assert store_vehicles(conn, msg, 1795931135, 130, payload) is False

    assert conn.execute(
        "SELECT COUNT(*) FROM snapshots").fetchone()[0] == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM vehicle_positions").fetchone()[0] == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM raw_payloads").fetchone()[0] == 1
    assert conn.execute(
        "SELECT COUNT(*) FROM fetches WHERE ok = 1").fetchone()[0] == 2


def test_raw_payload_is_archived_and_recoverable(conn):
    msg = make_message(1795931115, [{"id": "1583", "ts": 1795931100}])
    payload = msg.SerializeToString()
    store_vehicles(conn, msg, 1795931120, 140, payload)

    blob, raw_bytes = conn.execute(
        "SELECT payload, raw_bytes FROM raw_payloads").fetchone()
    assert zlib.decompress(blob) == payload
    assert raw_bytes == len(payload)


def test_record_failure_logs_error(conn):
    record_failure(conn, "trips", 1795931120, "ConnectTimeout", 15000)
    row = conn.execute(
        "SELECT feed, ok, error, latency_ms, snapshot_id FROM fetches"
    ).fetchone()
    assert row == ("trips", 0, "ConnectTimeout", 15000, None)


def test_trips_keep_only_next_n_stops_and_record_total(conn):
    msg = new_message(1795931115)
    e = msg.entity.add()
    e.id = "1"
    e.trip_update.trip.trip_id = "1286496"
    e.trip_update.trip.route_id = "062"
    e.trip_update.vehicle.id = "2228"
    e.trip_update.timestamp = 1795931100
    for seq in range(1, 26):
        stu = e.trip_update.stop_time_update.add()
        stu.stop_sequence = seq
        stu.stop_id = f"S{seq}"
        stu.arrival.time = 1795931200 + seq * 60

    store_trips(conn, msg, 1795931120, 150, msg.SerializeToString())

    trip = conn.execute(
        "SELECT trip_id, route_id, vehicle_id, update_timestamp, "
        "stops_in_update FROM trip_updates").fetchone()
    assert trip == ("1286496", "062", "2228", 1795931100, 25)
    count, first, last = conn.execute(
        "SELECT COUNT(*), MIN(stop_sequence), MAX(stop_sequence) "
        "FROM stop_predictions").fetchone()
    assert (count, first, last) == (MAX_STOPS_PER_TRIP, 1, MAX_STOPS_PER_TRIP)


def test_trip_with_missing_fields_and_departure_only_stop(conn):
    msg = new_message(1795931115)
    e = msg.entity.add()
    e.id = "1"
    e.trip_update.trip.trip_id = "1286056"  # no route, vehicle, or timestamp
    stu = e.trip_update.stop_time_update.add()
    stu.stop_sequence = 1
    stu.stop_id = "668"
    stu.departure.time = 1795928933  # a waiting bus: departure, no arrival

    store_trips(conn, msg, 1795931120, 150, msg.SerializeToString())

    trip = conn.execute(
        "SELECT trip_id, route_id, vehicle_id, update_timestamp "
        "FROM trip_updates").fetchone()
    assert trip == ("1286056", None, None, None)
    stop = conn.execute(
        "SELECT stop_id, arrival_time, departure_time "
        "FROM stop_predictions").fetchone()
    assert stop == ("668", None, 1795928933)


def test_empty_alerts_feed_is_stored_as_a_valid_snapshot(conn):
    msg = new_message(1795931116)  # header only, like SacRT's 15-byte alerts
    assert store_alerts(conn, msg, 1795931120, 120,
                        msg.SerializeToString()) is True

    snap = conn.execute(
        "SELECT feed, entity_count FROM snapshots").fetchone()
    assert snap == ("alerts", 0)
    assert conn.execute(
        "SELECT COUNT(*) FROM raw_payloads").fetchone()[0] == 1
