import json
from datetime import datetime


def parse_national(bronze_row: dict) -> list[dict]:
    """One bronze row -> zero or more silver rows"""
    payload = json.loads(bronze_row["payload"])
    if not payload:
        raise KeyError("data")
    silver_list = []
    for item in payload["data"]:
        silver_list.append(
            {
                "kafka_topic": bronze_row["kafka_topic"],
                "kafka_partition": bronze_row["kafka_partition"],
                "kafka_offset": bronze_row["kafka_offset"],
                "fetched_at": bronze_row["fetched_at"],
                "period_from": datetime.fromisoformat(item["from"]),
                "period_to": datetime.fromisoformat(item["to"]),
                "forecast": item["intensity"]["forecast"],
                "actual": item["intensity"]["actual"],
                "intensity_index": item["intensity"]["index"],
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


def parse_regional(bronze_row: dict) -> list[dict]:
    """One bronze row -> one silver row per region per half-hour."""
    payload = json.loads(bronze_row["payload"])
    rows = []
    for period in payload["data"]:
        for region in period["regions"]:
            rows.append(
                {
                    "kafka_topic": bronze_row["kafka_topic"],
                    "kafka_partition": bronze_row["kafka_partition"],
                    "kafka_offset": bronze_row["kafka_offset"],
                    "fetched_at": bronze_row["fetched_at"],
                    "period_from": datetime.fromisoformat(period["from"]),
                    "period_to": datetime.fromisoformat(period["to"]),
                    "region_id": region["regionid"],
                    "region_name": region["shortname"],
                    "forecast": region["intensity"]["forecast"],
                    "intensity_index": region["intensity"]["index"],
                }
            )
    return rows
