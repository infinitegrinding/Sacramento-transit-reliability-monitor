"""Collection loop: poll feeds, store new versions, log failures."""
import argparse
import time

import requests
from google.protobuf.message import DecodeError

from .db import connect, init_db
from .feeds import FEED_URLS, decode_feed, fetch_payload
from .storage import record_failure, store_alerts, store_trips, store_vehicles

STORERS = {"vehicles": store_vehicles, "trips": store_trips, "alerts": store_alerts}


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

    is_new = STORERS[feed](conn, message, collected_at, latency_ms,
                           payload)
    return "new" if is_new else "duplicate"


def run(db_path, interval, minutes, feeds) -> None:
    conn = connect(db_path)
    init_db(conn)
    end = time.time() + minutes * 60 if minutes else None
    print(f"Collecting {', '.join(feeds)} every {interval}s into {db_path}. "
          "Ctrl+C to stop.")
    try:
        while end is None or time.time() < end:
            cycle_start = time.monotonic()
            for feed in feeds:
                outcome = collect_once(conn, feed)
                print(f"{time.strftime('%H:%M:%S')} {feed}: {outcome}")
            time.sleep(max(0, interval - (time.monotonic() - cycle_start)))
    except KeyboardInterrupt:
        print("Stopped.")
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="data/sacrt.db")
    parser.add_argument("--interval", type=float, default=15)
    parser.add_argument("--minutes", type=float, default=None,
                        help="stop after this many minutes (default: run forever)")
    args = parser.parse_args()
    run(args.db, args.interval, args.minutes, feeds=list(STORERS))


if __name__ == "__main__":
    main()
