"""Test sans réseau ni Kafka : python3 ingestion/test_gbfs_producer.py"""
import json

from gbfs_producer import feed_urls, publish, to_messages


class FakeProducer:
    def __init__(self, error=None, pending=0):
        self.error, self.pending, self.sent = error, pending, []

    def produce(self, topic, value, key, on_delivery):
        self.sent.append((topic, key, value))
        on_delivery(self.error, None)

    def flush(self, timeout):
        return self.pending


def fails(producer, feed):
    try:
        publish(producer, "t", feed)
    except RuntimeError:
        return True
    return False


feed = {"last_updated": 100, "data": {"stations": [
    {"station_id": "a", "num_bikes_available": 0},
    {"station_id": "b", "num_bikes_available": 5},
]}}

messages = to_messages(feed)
assert [k for k, _ in messages] == ["a", "b"]
assert json.loads(messages[0][1]) == {"station_id": "a", "num_bikes_available": 0, "last_updated": 100}

index = {"data": {"en": {"feeds": [{"name": "station_status", "url": "http://x"}]}}}
assert feed_urls(index) == {"station_status": "http://x"}

ok = FakeProducer()
publish(ok, "t", feed)
assert len(ok.sent) == 2
# Une perte doit se voir, jamais passer pour un succès.
assert fails(FakeProducer(error="refus"), feed)
assert fails(FakeProducer(pending=1), feed)
assert fails(FakeProducer(), {"last_updated": 1, "data": {"stations": []}})
print("OK")
