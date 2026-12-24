import json
from datetime import UTC, date, datetime

import pytest

from grid_pulse.consumer.silver import (
    latest_fuelhh,
    latest_per_period,
    parse_fuelhh,
    parse_national,
    parse_regional,
    to_settlement,
)

NATIONAL_ROW = {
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

REGIONAL_ROW = {
    **NATIONAL_ROW,
    "kafka_topic": "carbon.regional.raw",
    "payload": json.dumps(
        {
            "data": [
                {
                    "from": "2026-12-17T20:30Z",
                    "to": "2026-12-17T21:00Z",
                    "regions": [
                        {
                            "regionid": 1,
                            "shortname": "North Scotland",
                            "intensity": {"forecast": 0, "index": "very low"},
                        },
                        {
                            "regionid": 13,
                            "shortname": "London",
                            "intensity": {"forecast": 150, "index": "moderate"},
                        },
                    ],
                }
            ]
        }
    ),
}

FUELHH_ROW = {
    **NATIONAL_ROW,
    "kafka_topic": "elexon.fuelhh.raw",
    "payload": json.dumps(
        {
            "data": [
                {
                    "publishTime": "2026-12-21T19:00:00Z",
                    "startTime": "2026-12-21T18:30:00Z",
                    "settlementDate": "2026-12-21",
                    "settlementPeriod": 38,
                    "fuelType": "BIOMASS",
                    "generation": 3226,
                },
                {
                    "publishTime": "2026-12-21T19:00:00Z",
                    "startTime": "2026-12-21T18:30:00Z",
                    "settlementDate": "2026-12-21",
                    "settlementPeriod": 38,
                    "fuelType": "PS",
                    "generation": -250,
                },
            ]
        }
    ),
}


def test_parse_national_returns_one_row_per_half_hour() -> None:
    rows = parse_national(NATIONAL_ROW)

    assert len(rows) == 1
    row = rows[0]
    assert row["period_from"] == datetime(2026, 12, 17, 20, 0, tzinfo=UTC)
    assert row["period_to"] == datetime(2026, 12, 17, 20, 30, tzinfo=UTC)
    assert row["settlement_period"] == 41
    assert row["forecast"] == 110
    assert row["actual"] == 113
    assert row["intensity_index"] == "moderate"
    assert row["kafka_topic"] == NATIONAL_ROW["kafka_topic"]
    assert row["kafka_partition"] == NATIONAL_ROW["kafka_partition"]
    assert row["kafka_offset"] == NATIONAL_ROW["kafka_offset"]
    assert row["fetched_at"] == NATIONAL_ROW["fetched_at"]


def test_parse_national_empty_payload_raises() -> None:
    empty_row = {**NATIONAL_ROW, "payload": json.dumps({})}
    with pytest.raises(KeyError):
        parse_national(empty_row)


def test_parse_national_empty_payload_list_returns_no_rows() -> None:
    empty_row = {**NATIONAL_ROW, "payload": json.dumps({"data": []})}
    rows = parse_national(empty_row)

    assert rows == []


def test_latest_per_period_national_keeps_newest_fetch() -> None:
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


def test_parse_regional_returns_one_row_per_region() -> None:
    shared = {
        "kafka_topic": "carbon.regional.raw",
        "kafka_partition": 0,
        "kafka_offset": 5,
        "fetched_at": datetime(2026, 12, 17, 20, 55, tzinfo=UTC),
        "period_from": datetime(2026, 12, 17, 20, 30, tzinfo=UTC),
        "period_to": datetime(2026, 12, 17, 21, 0, tzinfo=UTC),
        "settlement_date": date(2026, 12, 17),
        "settlement_period": 42,
    }

    assert parse_regional(REGIONAL_ROW) == [
        {
            **shared,
            "region_id": 1,
            "region_name": "North Scotland",
            "forecast": 0,
            "intensity_index": "very low",
        },
        {
            **shared,
            "region_id": 13,
            "region_name": "London",
            "forecast": 150,
            "intensity_index": "moderate",
        },
    ]


def test_latest_per_period_regional_keeps_newest_fetch_per_region() -> None:
    period = datetime(2026, 12, 17, 20, 30, tzinfo=UTC)
    older = datetime(2026, 12, 17, 20, 49, tzinfo=UTC)
    newer = datetime(2026, 12, 17, 20, 55, tzinfo=UTC)
    rows = [
        {
            "kafka_offset": 0,
            "fetched_at": older,
            "region_id": 1,
            "period_from": period,
        },
        {
            "kafka_offset": 0,
            "fetched_at": older,
            "region_id": 13,
            "period_from": period,
        },
        {
            "kafka_offset": 1,
            "fetched_at": newer,
            "region_id": 1,
            "period_from": period,
        },
    ]
    result = latest_per_period(rows)

    assert result == [
        {
            "kafka_offset": 1,
            "fetched_at": newer,
            "region_id": 1,
            "period_from": period,
        },
        {
            "kafka_offset": 0,
            "fetched_at": older,
            "region_id": 13,
            "period_from": period,
        },
    ]


def test_parse_fuelhh_returns_one_row_per_fuel_type() -> None:
    shared = {
        "kafka_topic": "elexon.fuelhh.raw",
        "kafka_partition": 0,
        "kafka_offset": 5,
        "fetched_at": datetime(2026, 12, 17, 20, 55, tzinfo=UTC),
        "period_from": datetime(2026, 12, 21, 18, 30, tzinfo=UTC),
        "period_to": datetime(2026, 12, 21, 19, 0, tzinfo=UTC),
        "settlement_date": date(2026, 12, 21),
        "settlement_period": 38,
        "publish_time": datetime(2026, 12, 21, 19, 0, tzinfo=UTC),
    }

    assert parse_fuelhh(FUELHH_ROW) == [
        {**shared, "fuel_type": "BIOMASS", "generation_mw": 3226},
        {**shared, "fuel_type": "PS", "generation_mw": -250},
    ]


def fuelhh_version(fuel_type: str, published: int, fetched: int, mw: int) -> dict:
    return {
        "settlement_date": date(2026, 12, 21),
        "settlement_period": 38,
        "fuel_type": fuel_type,
        "publish_time": datetime(2026, 12, 21, 19, published, tzinfo=UTC),
        "fetched_at": datetime(2026, 12, 21, 20, fetched, tzinfo=UTC),
        "kafka_offset": fetched,
        "generation_mw": mw,
    }


def test_latest_fuelhh_chooses_newer_publish_time_over_newer_fetch() -> None:
    rows = [
        fuelhh_version("BIOMASS", published=0, fetched=30, mw=3226),  # old figure, fetched late
        fuelhh_version("BIOMASS", published=5, fetched=10, mw=3300),  # revised figure
        fuelhh_version("PS", published=0, fetched=10, mw=-250),
    ]

    assert latest_fuelhh(rows) == [rows[1], rows[2]]


@pytest.mark.parametrize(
    ("period_from", "expected"),
    [
        # winter: UK time matches UTC
        (datetime(2026, 12, 21, 18, 30, tzinfo=UTC), (date(2026, 12, 21), 38)),
        # summer: 23:00 UTC is already the next day in the UK
        (datetime(2027, 6, 30, 23, 0, tzinfo=UTC), (date(2027, 7, 1), 1)),
        # spring forward: the last period of a 46-period day
        (datetime(2027, 3, 28, 22, 30, tzinfo=UTC), (date(2027, 3, 28), 46)),
        # autumn back: the last period of a 50-period day
        (datetime(2027, 10, 31, 23, 30, tzinfo=UTC), (date(2027, 10, 31), 50)),
    ],
    ids=["winter", "bst-new-day", "46-period-day", "50-period-day"],
)
def test_to_settlement(period_from: datetime, expected: tuple[date, int]) -> None:
    assert to_settlement(period_from) == expected
