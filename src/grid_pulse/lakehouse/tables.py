from pyiceberg.catalog import Catalog
from pyiceberg.schema import Schema
from pyiceberg.table import Table

from grid_pulse.lakehouse.catalog import get_catalog
from grid_pulse.lakehouse.schemas import (
    BRONZE_DEAD_LETTER,
    BRONZE_RAW,
    SILVER_CARBON_NATIONAL,
    SILVER_CARBON_REGIONAL,
    SILVER_FUELHH,
)


def _get_table(namespace: str, table_name: str, schema: Schema, catalog: Catalog | None) -> Table:
    """Return <namespace>.<table_name>, creating the namespace and table if needed."""
    catalog = catalog or get_catalog()
    catalog.create_namespace_if_not_exists(namespace)
    return catalog.create_table_if_not_exists(f"{namespace}.{table_name}", schema=schema)


def get_bronze_carbon_table(catalog: Catalog | None = None) -> Table:
    """Return the bronze carbon table."""
    return _get_table("bronze", "carbon_raw", BRONZE_RAW, catalog)


def get_bronze_elexon_table(catalog: Catalog | None = None) -> Table:
    """Return the bronze elexon table."""
    return _get_table("bronze", "elexon_raw", BRONZE_RAW, catalog)


def get_dead_letter_table(catalog: Catalog | None = None) -> Table:
    """Return the dead letter table."""
    return _get_table("bronze", "dead_letter", BRONZE_DEAD_LETTER, catalog)


def get_silver_national_table(catalog: Catalog | None = None) -> Table:
    """Return the silver national table"""
    return _get_table("silver", "carbon_national", SILVER_CARBON_NATIONAL, catalog)


def get_silver_regional_table(catalog: Catalog | None = None) -> Table:
    """Return the silver regional table"""
    return _get_table("silver", "carbon_regional", SILVER_CARBON_REGIONAL, catalog)


def get_silver_fuelhh_table(catalog: Catalog | None = None) -> Table:
    """Return the silver FUELHH table"""
    return _get_table("silver", "fuelhh", SILVER_FUELHH, catalog)
