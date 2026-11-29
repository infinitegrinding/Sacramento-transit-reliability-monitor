from google.transit import gtfs_realtime_pb2

from sacrt_monitor.feeds import decode_feed


def test_decode_feed_reads_header_and_vehicle():
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    msg.header.timestamp = 1795931115
    entity = msg.entity.add()
    entity.id = "1"
    entity.vehicle.vehicle.id = "1583"
    entity.vehicle.position.latitude = 38.5690041
    entity.vehicle.position.longitude = -121.468857

    feed = decode_feed(msg.SerializeToString())

    assert feed.header.timestamp == 1795931115
    assert len(feed.entity) == 1
    assert feed.entity[0].vehicle.vehicle.id == "1583"


def test_decode_feed_accepts_empty_feed():
    # SacRT's alerts feed is header-only (15 bytes) when no alerts are active.
    msg = gtfs_realtime_pb2.FeedMessage()
    msg.header.gtfs_realtime_version = "2.0"
    msg.header.timestamp = 1795931116

    feed = decode_feed(msg.SerializeToString())

    assert len(feed.entity) == 0
    assert feed.header.timestamp == 1795931116
