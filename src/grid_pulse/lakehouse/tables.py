from pyiceberg.catalog import Catalog
from pyiceberg.table import Table

from grid_pulse.lakehouse.catalog import get_catalog
from grid_pulse.lakehouse.schemas import BRONZE_CARBON_DEAD_LETTER, BRONZE_CARBON_RAW


def get_bronze_table(catalog: Catalog | None = None) -> Table:
    """Return the bronze carbon table, creating the namespace and table if
    needed."""
    catalog = catalog or get_catalog()
    catalog.create_namespace_if_not_exists("bronze")
    return catalog.create_table_if_not_exists("bronze.carbon_raw", schema=BRONZE_CARBON_RAW)


def get_dead_letter_table(catalog: Catalog | None = None) -> Table:
    """Return the dead letter table, creating the namespace and table if
    needed."""
    catalog = catalog or get_catalog()
    catalog.create_namespace_if_not_exists("bronze")
    return catalog.create_table_if_not_exists(
        "bronze.carbon_dead_letter", schema=BRONZE_CARBON_DEAD_LETTER
    )
