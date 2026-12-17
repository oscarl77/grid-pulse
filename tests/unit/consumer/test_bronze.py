import json
from datetime import datetime

from grid_pulse.consumer.bronze import message_to_row


def test_message_to_row() -> None:
    envelope = {
        "source": "carbonintensity",
        "endpoint": "/intensity",
        "fetched_at": "2026-12-17T19:31:07+00:00",
        "payload": {"data": []},
    }
    row = message_to_row(
        topic="carbon.national.raw",
        partition=0,
        offset=7,
        value=json.dumps(envelope).encode("utf-8"),
    )

    assert row["kafka_topic"] == "carbon.national.raw"
    assert row["kafka_offset"] == 7
    assert row["source"] == "carbonintensity"
    assert row["endpoint"] == "/intensity"
    assert row["fetched_at"] == datetime.fromisoformat("2026-12-17T19:31:07+00:00")
    assert row["payload"] == json.dumps(envelope["payload"])
