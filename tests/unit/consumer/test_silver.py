import json
from datetime import UTC, datetime

import pytest

from grid_pulse.consumer.silver import latest_per_period, parse_national

BRONZE_ROW = {
    "kafka_topic": "carbon.national.raw",
    "kafka_partition": 0,
    "kafka_offset": 5,
    "fetched_at": datetime(2026, 12, 17, 20, 55, tzinfo=UTC),
    "payload": json.dumps(
        {
            "data": [
                {
                    "from": "2026-12-17T20:00Z",
                    "to": "2026-12-17T20:30Z",
                    "intensity": {"forecast": 110, "actual": 113, "index": "moderate"},
                }
            ]
        }
    ),
}


def test_parse_national_returns_one_row_per_half_hour() -> None:
    rows = parse_national(BRONZE_ROW)

    assert len(rows) == 1
    row = rows[0]
    assert row["period_from"] == datetime(2026, 12, 17, 20, 0, tzinfo=UTC)
    assert row["period_to"] == datetime(2026, 12, 17, 20, 30, tzinfo=UTC)
    assert row["forecast"] == 110
    assert row["actual"] == 113
    assert row["intensity_index"] == "moderate"
    assert row["kafka_topic"] == BRONZE_ROW["kafka_topic"]
    assert row["kafka_partition"] == BRONZE_ROW["kafka_partition"]
    assert row["kafka_offset"] == BRONZE_ROW["kafka_offset"]
    assert row["fetched_at"] == BRONZE_ROW["fetched_at"]


def test_parse_national_empty_payload_raises() -> None:
    empty_row = {**BRONZE_ROW, "payload": json.dumps({})}
    with pytest.raises(KeyError):
        parse_national(empty_row)


def test_parse_national_empty_payload_list_returns_no_rows() -> None:
    empty_row = {**BRONZE_ROW, "payload": json.dumps({"data": []})}
    rows = parse_national(empty_row)

    assert rows == []


def test_latest_per_period_keeps_newest_fetch() -> None:
    rows = [
        {
            "period_from": datetime(2026, 12, 17, 20, 0, tzinfo=UTC),
            "fetched_at": datetime(2026, 12, 17, 20, 49, tzinfo=UTC),
            "kafka_offset": 1,
            "actual": None,
        },
        {
            "period_from": datetime(2026, 12, 17, 20, 0, tzinfo=UTC),
            "fetched_at": datetime(2026, 12, 17, 20, 55, tzinfo=UTC),
            "kafka_offset": 3,
            "actual": 113,
        },
        {
            "period_from": datetime(2026, 12, 17, 20, 30, tzinfo=UTC),
            "fetched_at": datetime(2026, 12, 17, 21, 2, tzinfo=UTC),
            "kafka_offset": 4,
            "actual": 110,
        },
        {
            "period_from": datetime(2026, 12, 17, 20, 0, tzinfo=UTC),
            "fetched_at": datetime(2026, 12, 17, 20, 51, tzinfo=UTC),
            "kafka_offset": 2,
            "actual": 112,
        },
    ]
    result = latest_per_period(rows)
    matches = [r for r in result if r["period_from"] == datetime(2026, 12, 17, 20, 0, tzinfo=UTC)]

    assert len(result) == 2
    assert len(matches) == 1
    assert matches[0]["kafka_offset"] == 3
