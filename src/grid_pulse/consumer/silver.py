import json
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

UK = ZoneInfo("Europe/London")


def parse_national(bronze_row: dict) -> list[dict]:
    """One bronze row -> zero or more silver rows"""
    payload = json.loads(bronze_row["payload"])
    if not payload:
        raise KeyError("data")
    silver_list = []
    for item in payload["data"]:
        settlement_date, settlement_period = to_settlement(datetime.fromisoformat(item["from"]))
        silver_list.append(
            {
                "kafka_topic": bronze_row["kafka_topic"],
                "kafka_partition": bronze_row["kafka_partition"],
                "kafka_offset": bronze_row["kafka_offset"],
                "fetched_at": bronze_row["fetched_at"],
                "period_from": datetime.fromisoformat(item["from"]),
                "period_to": datetime.fromisoformat(item["to"]),
                "settlement_date": settlement_date,
                "settlement_period": settlement_period,
                "forecast": item["intensity"]["forecast"],
                "actual": item["intensity"]["actual"],
                "intensity_index": item["intensity"]["index"],
            }
        )
    return silver_list


def parse_regional(bronze_row: dict) -> list[dict]:
    """One bronze row -> one silver row per region per half-hour."""
    payload = json.loads(bronze_row["payload"])
    silver_list = []
    for period in payload["data"]:
        for region in period["regions"]:
            settlement_date, settlement_period = to_settlement(
                datetime.fromisoformat(period["from"])
            )
            silver_list.append(
                {
                    "kafka_topic": bronze_row["kafka_topic"],
                    "kafka_partition": bronze_row["kafka_partition"],
                    "kafka_offset": bronze_row["kafka_offset"],
                    "fetched_at": bronze_row["fetched_at"],
                    "period_from": datetime.fromisoformat(period["from"]),
                    "period_to": datetime.fromisoformat(period["to"]),
                    "settlement_date": settlement_date,
                    "settlement_period": settlement_period,
                    "region_id": region["regionid"],
                    "region_name": region["shortname"],
                    "forecast": region["intensity"]["forecast"],
                    "intensity_index": region["intensity"]["index"],
                }
            )
    return silver_list


def latest_per_period(rows: list[dict]) -> list[dict]:
    """Keep latest row per (period_from, region); national has no region."""
    latest = {}
    for row in rows:
        key = (row["period_from"], row.get("region_id"))
        if key not in latest or (row["fetched_at"], row["kafka_offset"]) > (
            latest[key]["fetched_at"],
            latest[key]["kafka_offset"],
        ):
            latest[key] = row
    return list(latest.values())


def parse_fuelhh(bronze_row: dict) -> list[dict]:
    """One bronze row -> one silver row per half-hour per fuel type."""
    payload = json.loads(bronze_row["payload"])
    silver_list = []
    for item in payload["data"]:
        silver_list.append(
            {
                "kafka_topic": bronze_row["kafka_topic"],
                "kafka_partition": bronze_row["kafka_partition"],
                "kafka_offset": bronze_row["kafka_offset"],
                "fetched_at": bronze_row["fetched_at"],
                "period_from": datetime.fromisoformat(item["startTime"]),
                "period_to": datetime.fromisoformat(item["startTime"]) + timedelta(minutes=30),
                "publish_time": datetime.fromisoformat(item["publishTime"]),
                "settlement_date": date.fromisoformat(item["settlementDate"]),
                "settlement_period": item["settlementPeriod"],
                "fuel_type": item["fuelType"],
                "generation_mw": item["generation"],
            }
        )
    return silver_list


def latest_fuelhh(rows: list[dict]) -> list[dict]:
    """Keep one row per (settlement_date, settlement_period, fuel_type):
    the latest publish_time, then fetched_at."""
    latest = {}
    for row in rows:
        key = (row["settlement_date"], row["settlement_period"], row["fuel_type"])
        if key not in latest or (row["publish_time"], row["fetched_at"], row["kafka_offset"]) > (
            latest[key]["publish_time"],
            latest[key]["fetched_at"],
            latest[key]["kafka_offset"],
        ):
            latest[key] = row
    return list(latest.values())


def to_settlement(period_from: datetime) -> tuple[date, int]:
    """UTC start of a half-hour -> (UK settlement date, settlement period)."""
    settlement_date = period_from.astimezone(UK).date()
    uk_midnight = datetime(
        settlement_date.year, settlement_date.month, settlement_date.day, tzinfo=UK
    )
    uk_midnight_utc = uk_midnight.astimezone(UTC)
    period = (period_from - uk_midnight_utc) // timedelta(minutes=30) + 1
    return (settlement_date, period)
