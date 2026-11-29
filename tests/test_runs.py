import pytest

from sacrt_monitor.collector import run
from sacrt_monitor.db import connect, init_db
from sacrt_monitor.storage import end_run, heartbeat, start_run


@pytest.fixture
def conn():
    c = connect(":memory:")
    init_db(c)
    yield c
    c.close()


def test_run_lifecycle_is_recorded(conn):
    run_id = start_run(conn, 1795931000, 15.0, ["vehicles", "trips"])
    row = conn.execute(
        "SELECT started_at, last_heartbeat_at, ended_at, end_reason, "
        "interval_s, feeds FROM collector_runs WHERE id = ?", (run_id,)
    ).fetchone()
    assert row == (1795931000, 1795931000, None, None, 15.0, "vehicles,trips")

    heartbeat(conn, run_id, 1795931015)
    row = conn.execute(
        "SELECT last_heartbeat_at, ended_at FROM collector_runs"
    ).fetchone()
    assert row == (1795931015, None)

    end_run(conn, run_id, 1795931030, "interrupted")
    row = conn.execute(
        "SELECT last_heartbeat_at, ended_at, end_reason FROM collector_runs"
    ).fetchone()
    assert row == (1795931030, 1795931030, "interrupted")


def test_unexpected_error_is_logged_and_does_not_stop_the_run(tmp_path):
    calls = []

    def flaky(conn, feed):
        calls.append(feed)
        if feed == "trips":
            raise RuntimeError("boom")
        return "new"

    db = tmp_path / "test.db"
    run(db, interval=0, minutes=0.001, feeds=["trips", "vehicles"],
        collect=flaky, sleep=lambda seconds: None)

    assert "vehicles" in calls  # kept going after trips raised
    conn = connect(db)
    failures = conn.execute(
        "SELECT COUNT(*) FROM fetches "
        "WHERE feed = 'trips' AND ok = 0 AND error = 'RuntimeError'"
    ).fetchone()[0]
    assert failures >= 1
    assert conn.execute(
        "SELECT end_reason FROM collector_runs").fetchone() == ("finished",)
    conn.close()
