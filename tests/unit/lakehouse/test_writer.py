import json
from datetime import UTC, date, datetime

from grid_pulse.consumer.bronze import message_to_row
from grid_pulse.lakehouse.catalog import get_catalog
from grid_pulse.lakehouse.tables import get_bronze_carbon_table, get_silver_national_table
from grid_pulse.lakehouse.writer import upsert_batch, write_batch

ENVELOPE = json.dumps(
    {
        "source": "carbonintensity",
        "endpoint": "/intensity",
        "fetched_at": "2026-12-17T19:31:07+00:00",
        "payload": {"data": []},
    }
).encode()


def test_write_batch_appends_rows(tmp_path) -> None:
    table = get_bronze_carbon_table(get_catalog(tmp_path))
    rows = [
        message_to_row("carbon.national.raw", 0, 0, ENVELOPE),
        message_to_row("carbon.national.raw", 0, 1, ENVELOPE),
    ]
    write_batch(table, rows)

    assert table.scan().to_arrow().num_rows == 2


def test_write_batch_with_no_rows_creates_no_snapshot(tmp_path) -> None:
    table = get_bronze_carbon_table(get_catalog(tmp_path))
    write_batch(table, [])

    assert table.metadata.snapshots == []


def test_upsert_batch_updates_existing_row(tmp_path) -> None:
    table = get_silver_national_table(get_catalog(tmp_path))
    first = {
        "kafka_topic": "carbon.national.raw",
        "kafka_partition": 0,
        "kafka_offset": 0,
        "fetched_at": datetime(2026, 12, 17, 20, 5, tzinfo=UTC),
        "period_from": datetime(2026, 12, 17, 20, 0, tzinfo=UTC),
        "period_to": datetime(2026, 12, 17, 20, 30, tzinfo=UTC),
        "settlement_date": date(2026, 12, 17),
        "settlement_period": 41,
        "forecast": 110,
        "actual": None,
        "intensity_index": "moderate",
    }
    revised = {**first, "kafka_offset": 1, "actual": 133}
    upsert_batch(table, [first])
    upsert_batch(table, [revised])
    result = table.scan().to_arrow().to_pylist()

    assert len(result) == 1
    assert result[0]["actual"] == 133
