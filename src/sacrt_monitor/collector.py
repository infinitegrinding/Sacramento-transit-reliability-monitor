"""Collection loop: poll feeds, store new versions, log failures."""
import argparse
import logging
import signal
import time

import requests
from google.protobuf.message import DecodeError

from .db import connect, init_db
from .feeds import FEED_URLS, decode_feed, fetch_payload
from .storage import (
    end_run,
    heartbeat,
    record_failure,
    start_run,
    store_alerts,
    store_trips,
    store_vehicles,
)

log = logging.getLogger("sacrt_monitor")

STORERS = {
    "vehicles": store_vehicles,
    "trips": store_trips,
    "alerts": store_alerts,
}


def collect_once(conn, feed, fetch=fetch_payload, clock=time.time) -> str:
    """Fetch, decode, and store one feed.

    Returns "new", "duplicate", or "failed". Network and decode errors are
    logged to the database instead of crashing the collector.
    """
    started = clock()
    collected_at = int(started)
    try:
        payload = fetch(FEED_URLS[feed])
        latency_ms = int((clock() - started) * 1000)
        message = decode_feed(payload)
    except (requests.RequestException, DecodeError) as exc:
        latency_ms = int((clock() - started) * 1000)
        record_failure(conn, feed, collected_at, type(exc).__name__,
                       latency_ms)
        return "failed"

    is_new = STORERS[feed](conn, message, collected_at, latency_ms, payload)
    return "new" if is_new else "duplicate"


def _best_effort(action, *args) -> None:
    """Run bookkeeping that must never stop the collector."""
    try:
        action(*args)
    except Exception:
        log.exception("bookkeeping failed: %s", action.__name__)


def _raise_interrupt(signum, frame):
    raise KeyboardInterrupt  # treat SIGTERM like Ctrl+C: stop cleanly


def run(db_path, interval, minutes, feeds, collect=collect_once,
        sleep=time.sleep) -> None:
    conn = connect(db_path)
    init_db(conn)
    previous_handler = signal.signal(signal.SIGTERM, _raise_interrupt)
    run_id = start_run(conn, int(time.time()), interval, feeds)
    end = time.time() + minutes * 60 if minutes else None
    reason = "finished"
    log.info("Collecting %s every %ss into %s. Ctrl+C to stop.",
             ", ".join(feeds), interval, db_path)
    try:
        while end is None or time.time() < end:
            cycle_start = time.monotonic()
            for feed in feeds:
                try:
                    outcome = collect(conn, feed)
                except Exception as exc:  # last-resort net: keep collecting
                    log.exception("unexpected error collecting %s", feed)
                    outcome = "error"
                    _best_effort(record_failure, conn, feed,
                                 int(time.time()), type(exc).__name__)
                log.info("%s: %s", feed, outcome)
            _best_effort(heartbeat, conn, run_id, int(time.time()))
            sleep(max(0, interval - (time.monotonic() - cycle_start)))
    except KeyboardInterrupt:
        reason = "interrupted"
    finally:
        _best_effort(end_run, conn, run_id, int(time.time()), reason)
        conn.close()
        signal.signal(signal.SIGTERM, previous_handler)
        log.info("Stopped (%s).", reason)


def main() -> None:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="data/sacrt.db")
    parser.add_argument("--interval", type=float, default=15)
    parser.add_argument("--minutes", type=float, default=None,
                        help="stop after this many minutes (default: run forever)")
    args = parser.parse_args()
    run(args.db, args.interval, args.minutes, feeds=list(STORERS))


if __name__ == "__main__":
    main()
