import json

from grid_pulse.ingestion import poller


class FakeProducer:
    def __init__(self) -> None:
        self.sent = []

    def produce(self, topic, key, value, on_delivery) -> None:
        self.sent.append(json.loads(value))


def failing_fetch() -> dict:
    raise RuntimeError("API down")


def test_one_failing_feed_does_not_stop_others(monkeypatch) -> None:
    monkeypatch.setattr(poller, "fetch_national_intensity", failing_fetch)
    monkeypatch.setattr(poller, "fetch_regional_intensity", lambda: {"data": []})
    monkeypatch.setattr(poller, "fetch_fuelhh", lambda: {"data": []})
    producer = FakeProducer()

    poller.poll_once(producer)

    assert [m["endpoint"] for m in producer.sent] == ["/regional", "/datasets/FUELHH"]
