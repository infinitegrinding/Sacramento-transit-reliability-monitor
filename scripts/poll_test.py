"""Poll all three SacRT feeds and log how they behave.

Usage: python scripts/poll_test.py [minutes] [interval_seconds]
"""
import sys
import time

import requests
from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2

FEEDS = {
    "vehicles": "https://bustime.sacrt.com/gtfsrt/vehicles",
    "trips": "https://bustime.sacrt.com/gtfsrt/trips",
    "alerts": "https://bustime.sacrt.com/gtfsrt/alerts",
}

HEADERS = {"User-Agent": "sacramento-transit-reliability-monitor (research project; github.com/infinitegrinding)"}


def poll_once(url: str) -> dict:
    started = time.time()
    try:
        response = requests.get(url, timeout=15, headers=HEADERS)
        response.raise_for_status()
        feed = gtfs_realtime_pb2.FeedMessage()
        feed.ParseFromString(response.content)
    except (requests.RequestException, DecodeError) as exc:
        return {"ok": False, "error": type(exc).__name__,
                "latency": time.time() - started}
    return {
        "ok": True,
        "latency": time.time() - started,
        "bytes": len(response.content),
        "entities": len(feed.entity),
        "header_ts": feed.header.timestamp,
    }


def main() -> None:
    minutes = float(sys.argv[1]) if len(sys.argv) > 1 else 10
    interval = float(sys.argv[2]) if len(sys.argv) > 2 else 30
    last_header: dict[str, int] = {}
    end = time.time() + minutes * 60

    print("time,feed,result,latency_s,bytes,entities,header_age_s,header_changed")
    while time.time() < end:
        cycle_start = time.time()
        for name, url in FEEDS.items():
            r = poll_once(url)
            now = int(time.time())
            if r["ok"]:
                changed = last_header.get(name) != r["header_ts"]
                last_header[name] = r["header_ts"]
                print(f"{now},{name},ok,{r['latency']:.2f},{r['bytes']},"
                      f"{r['entities']},{now - r['header_ts']},{changed}")
            else:
                print(f"{now},{name},{r['error']},{r['latency']:.2f},,,,")
        time.sleep(max(0, interval - (time.time() - cycle_start)))


if __name__ == "__main__":
    main()
