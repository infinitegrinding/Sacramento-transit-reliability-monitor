import sqlite3

import pytest

from sacrt_monitor.db import connect, init_db


@pytest.fixture
def conn():
    c = connect(":memory:")
    init_db(c)
    yield c
    c.close()


def test_init_creates_tables(conn):
    names = {r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert {"snapshots", "fetches", "vehicle_positions"} <= names


def test_init_is_idempotent(conn):
    init_db(conn)  # second call must not raise


def test_duplicate_feed_version_rejected(conn):
    sql = ("INSERT INTO snapshots (feed, header_timestamp, "
           "first_collected_at, entity_count) VALUES (?, ?, ?, ?)")
    conn.execute(sql, ("vehicles", 1795931115, 1795931120, 48))
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(sql, ("vehicles", 1795931115, 1795931135, 48))


def test_vehicle_position_requires_real_snapshot(conn):
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO vehicle_positions (snapshot_id, vehicle_id) "
            "VALUES (999, '1583')")
