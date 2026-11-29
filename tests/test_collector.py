import pytest
import requests
from google.transit import gtfs_realtime_pb2

from sacrt_monitor.collector import collect_once
from sacrt_monitor.db import connect, init_db


@pytest.fixture
def conn():
    c = connect(":memory:")
    init_db(c)
    yield c
    c.close()


def vehicles_payload(header_ts):
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    msg.header.timestamp = header_ts
    e = msg.entity.add()
    e.id = "1"
    e.vehicle.vehicle.id = "1583"
    e.vehicle.position.latitude = 38.5
    e.vehicle.position.longitude = -121.4
    return msg.SerializeToString()


def test_new_then_duplicate_version(conn):
    payload = vehicles_payload(1795931115)
    assert collect_once(conn, "vehicles", fetch=lambda url: payload) == "new"
    assert collect_once(conn, "vehicles", fetch=lambda url: payload) == "duplicate"
    assert conn.execute("SELECT COUNT(*) FROM snapshots").fetchone()[0] == 1
    assert conn.execute("SELECT COUNT(*) FROM fetches").fetchone()[0] == 2


def test_network_error_is_logged_not_raised(conn):
    def broken(url):
        raise requests.ConnectionError("network down")

    assert collect_once(conn, "vehicles", fetch=broken) == "failed"
    row = conn.execute("SELECT ok, error FROM fetches").fetchone()
    assert row == (0, "ConnectionError")
