"""Fetch one SacRT GTFS-Realtime feed and print a summary.

Usage: python scripts/inspect_feed.py [vehicles|trips|alerts]
"""
import sys
import time

import requests
from google.transit import gtfs_realtime_pb2

FEEDS = {
    "vehicles": "https://bustime.sacrt.com/gtfsrt/vehicles",
    "trips": "https://bustime.sacrt.com/gtfsrt/trips",
    "alerts": "https://bustime.sacrt.com/gtfsrt/alerts",
}


def fetch_feed(url: str) -> gtfs_realtime_pb2.FeedMessage:
    """Download a feed and decode the Protocol Buffer payload."""
    response = requests.get(url, timeout=15)
    response.raise_for_status()
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)
    return feed


def main() -> None:
    name = sys.argv[1] if len(sys.argv) > 1 else "vehicles"
    if name not in FEEDS:
        sys.exit(f"Unknown feed '{name}'. Choose from: {', '.join(FEEDS)}")

    feed = fetch_feed(FEEDS[name])
    now = int(time.time())
    header_ts = feed.header.timestamp

    print(f"Feed: {name}")
    print(f"GTFS-RT version: {feed.header.gtfs_realtime_version}")
    print(f"Header timestamp: {header_ts} (age: {now - header_ts}s)")
    print(f"Entity count: {len(feed.entity)}")
    print("--- first 3 entities ---")
    for entity in feed.entity[:3]:
        print(entity)


if __name__ == "__main__":
    main()
