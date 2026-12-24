import json
from datetime import UTC, datetime

from grid_pulse.consumer.silver_job import build_silver
from grid_pulse.lakehouse.catalog import get_catalog
from grid_pulse.lakehouse.tables import (
    get_bronze_carbon_table,
    get_bronze_elexon_table,
    get_silver_fuelhh_table,
    get_silver_national_table,
    get_silver_regional_table,
)
from grid_pulse.lakehouse.writer import write_batch


def bronze_row(offset: int, minute: int, payload: dict) -> dict:
    return {
        "kafka_topic": "carbon.national.raw",
        "kafka_partition": 0,
        "kafka_offset": offset,
        "source": "carbonintensity",
        "endpoint": "/intensity",
        "fetched_at": datetime(2026, 12, 17, 20, minute, tzinfo=UTC),
        "payload": json.dumps(payload),
    }


def national_payload(
    actual: int | None,
    start: str = "2026-12-17T20:00Z",
    end: str = "2026-12-17T20:30Z",
) -> dict:
    return {
        "data": [
            {
                "from": start,
                "to": end,
                "intensity": {"forecast": 110, "actual": actual, "index": "moderate"},
            }
        ]
    }


def regional_payload() -> dict:
    return {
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
                ],
            }
        ]
    }


def fuelhh_payload(published: str, generation: int, fuel_type: str = "WIND") -> dict:
    return {
        "data": [
            {
                "publishTime": published,
                "startTime": "2026-12-17T20:00:00Z",
                "settlementDate": "2026-12-17",
                "settlementPeriod": 41,
                "fuelType": fuel_type,
                "generation": generation,
            }
        ]
    }


def test_build_silver_dedupes_skips_bad_rows_and_is_idempotent(tmp_path) -> None:
    catalog = get_catalog(tmp_path)
    write_batch(
        get_bronze_carbon_table(catalog),
        [
            bronze_row(2, 15, {}),
            bronze_row(0, 5, national_payload(None)),
            bronze_row(1, 10, national_payload(113)),
            {**bronze_row(3, 20, regional_payload()), "kafka_topic": "carbon.regional.raw"},
        ],
    )
    build_silver(catalog)
    build_silver(catalog)
    national = get_silver_national_table(catalog).scan().to_arrow().to_pylist()

    assert len(national) == 1
    assert national[0]["actual"] == 113
    assert national[0]["settlement_period"] == 41

    regional = get_silver_regional_table(catalog).scan().to_arrow().to_pylist()

    assert len(regional) == 1
    assert regional[0]["region_id"] == 1
    assert regional[0]["forecast"] == 0


def test_build_silver_ignores_rows_fetched_before_since(tmp_path) -> None:
    catalog = get_catalog(tmp_path)
    write_batch(
        get_bronze_carbon_table(catalog),
        [
            bronze_row(0, 5, national_payload(113)),
            bronze_row(
                1, 35, national_payload(110, start="2026-12-17T20:30Z", end="2026-12-17T21:00Z")
            ),
        ],
    )
    build_silver(catalog, since=datetime(2026, 12, 17, 20, 35, tzinfo=UTC))
    national = get_silver_national_table(catalog).scan().to_arrow().to_pylist()

    assert len(national) == 1
    assert national[0]["period_from"] == datetime(2026, 12, 17, 20, 30, tzinfo=UTC)


def test_build_silver_keeps_latest_fuelhh_publication(tmp_path) -> None:
    catalog = get_catalog(tmp_path)
    elexon = {
        "kafka_topic": "elexon.fuelhh.raw",
        "source": "elexon",
        "endpoint": "/datasets/FUELHH",
    }
    write_batch(
        get_bronze_elexon_table(catalog),
        [
            {**bronze_row(0, 5, fuelhh_payload("2026-12-17T20:30:00Z", 8000)), **elexon},
            {**bronze_row(1, 10, fuelhh_payload("2026-12-17T21:00:00Z", 8100)), **elexon},
            {
                **bronze_row(2, 10, fuelhh_payload("2026-12-17T21:00:00Z", 8200, "NUCLEAR")),
                **elexon,
            },
        ],
    )
    build_silver(catalog)
    result = get_silver_fuelhh_table(catalog).scan().to_arrow().to_pylist()

    assert len(result) == 2
    assert {r["fuel_type"]: r["generation_mw"] for r in result} == {"WIND": 8100, "NUCLEAR": 8200}
