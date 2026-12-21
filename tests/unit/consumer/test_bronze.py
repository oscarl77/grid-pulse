import json
from datetime import datetime

from grid_pulse.consumer.bronze import RawMessage, group_by_topic, message_to_row, split_messages

VALID = json.dumps(
    {
        "source": "carbonintensity",
        "endpoint": "/intensity",
        "fetched_at": "2026-12-17T19:31:07+00:00",
        "payload": {"data": []},
    }
).encode()


def test_split_messages_separates_good_and_bad() -> None:
    messages = [
        RawMessage("carbon.national.raw", 0, 0, VALID),  # good
        RawMessage("carbon.national.raw", 0, 1, b"not json"),  # invalid JSON
        RawMessage("carbon.national.raw", 0, 2, b'{"source": "x"}'),  # missing keys
        RawMessage("carbon.national.raw", 0, 3, None),  # tombstone
    ]

    good, bad = split_messages(messages)
    assert [r["kafka_offset"] for r in good] == [0]
    assert [r["kafka_offset"] for r in bad] == [1, 2, 3]
    assert all(r["error"] for r in bad)
    assert bad[0]["raw_value"] == b"not json"
    assert bad[2]["raw_value"] is None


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


def test_group_by_topic() -> None:
    rows = [
        {"kafka_topic": "carbon.national.raw", "kafka_offset": 0},
        {"kafka_topic": "elexon.fuelhh.raw", "kafka_offset": 0},
        {"kafka_topic": "carbon.national.raw", "kafka_offset": 1},
    ]

    groups = group_by_topic(rows)

    assert set(groups) == {"carbon.national.raw", "elexon.fuelhh.raw"}
    assert [r["kafka_offset"] for r in groups["carbon.national.raw"]] == [0, 1]
    assert [r["kafka_offset"] for r in groups["elexon.fuelhh.raw"]] == [0]
