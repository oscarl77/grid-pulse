import json

from grid_pulse.consumer.bronze import message_to_row
from grid_pulse.lakehouse.catalog import get_catalog
from grid_pulse.lakehouse.tables import get_bronze_carbon_table
from grid_pulse.lakehouse.writer import write_batch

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
