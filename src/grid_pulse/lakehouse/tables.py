from pyiceberg.catalog import Catalog
from pyiceberg.schema import Schema
from pyiceberg.table import Table

from grid_pulse.lakehouse.catalog import get_catalog
from grid_pulse.lakehouse.schemas import BRONZE_DEAD_LETTER, BRONZE_RAW


def _get_table(name: str, schema: Schema, catalog: Catalog | None) -> Table:
    """Return bronze.<name>, creating the namespace and table if needed."""
    catalog = catalog or get_catalog()
    catalog.create_namespace_if_not_exists("bronze")
    return catalog.create_table_if_not_exists(f"bronze.{name}", schema=schema)


def get_bronze_carbon_table(catalog: Catalog | None = None) -> Table:
    """Return the bronze carbon table."""
    return _get_table("carbon_raw", BRONZE_RAW, catalog)


def get_bronze_elexon_table(catalog: Catalog | None = None) -> Table:
    """Return the bronze elexon table."""
    return _get_table("elexon_raw", BRONZE_RAW, catalog)


def get_dead_letter_table(catalog: Catalog | None = None) -> Table:
    """Return the dead letter table."""
    return _get_table("dead_letter", BRONZE_DEAD_LETTER, catalog)
