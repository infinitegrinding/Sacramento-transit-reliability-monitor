"""Fetching and decoding SacRT GTFS-Realtime feeds."""
import requests
from google.transit import gtfs_realtime_pb2

FEED_URLS = {
    "vehicles": "https://bustime.sacrt.com/gtfsrt/vehicles",
    "trips": "https://bustime.sacrt.com/gtfsrt/trips",
    "alerts": "https://bustime.sacrt.com/gtfsrt/alerts",
}

USER_AGENT = (
    "sacramento-transit-reliability-monitor "
    "(research project; github.com/infinitegrinding)"
)


def decode_feed(payload: bytes) -> gtfs_realtime_pb2.FeedMessage:
    """Decode a raw Protocol Buffer payload into a FeedMessage."""
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(payload)
    return feed


def fetch_feed(url: str, timeout: float = 15) -> gtfs_realtime_pb2.FeedMessage:
    """Download and decode one feed. Raises on network or HTTP errors."""
    response = requests.get(
        url, timeout=timeout, headers={"User-Agent": USER_AGENT}
    )
    response.raise_for_status()
    return decode_feed(response.content)
