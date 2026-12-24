import pyarrow as pa
from pyiceberg.table import Table


def write_batch(table: Table, rows: list[dict]) -> None:
    """Append rows to an Iceberg table as one commit. Does nothing for an
    empty batch."""
    if not rows:
        return
    arrow_table = pa.Table.from_pylist(rows, schema=table.schema().as_arrow())
    table.append(arrow_table)


def upsert_batch(table: Table, rows: list[dict]) -> tuple[int, int]:
    """Insert new rows and update existing ones, matched on the table's
    identifier fields.
    Returns (rows inserted, rows updated)."""
    if not rows:
        return 0, 0
    arrow_table = pa.Table.from_pylist(rows, schema=table.schema().as_arrow())
    result = table.upsert(arrow_table)
    return result.rows_inserted, result.rows_updated
