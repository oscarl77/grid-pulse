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
    """Keep one row per period_from: the one with the latest fetched_at."""
    latest = {}
    for row in rows:
        key = row["period_from"]
        if key not in latest or (row["fetched_at"], row["kafka_offset"]) > (
            latest[key]["fetched_at"],
            latest[key]["kafka_offset"],
        ):
            latest[key] = row
    return list(latest.values())
