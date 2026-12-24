import pyarrow as pa
from pyiceberg.table import Table


def write_batch(table: Table, rows: list[dict]) -> None:
    """Append rows to an Iceberg table as one commit. Does nothing for an
    empty batch."""
    if not rows:
        return
    arrow_table = pa.Table.from_pylist(rows, schema=table.schema().as_arrow())
    table.append(arrow_table)


def upsert_batch(table: Table, rows: list[dict]) -> None:
    """Insert new rows and update existing ones, matched on the table's
    identifier fields."""
    if not rows:
        return
    arrow_table = pa.Table.from_pylist(rows, schema=table.schema().as_arrow())
    table.upsert(arrow_table)
