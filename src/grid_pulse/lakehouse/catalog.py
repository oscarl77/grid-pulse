from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog

from grid_pulse.config import WAREHOUSE_DIR


def get_catalog(warehouse_dir: Path = WAREHOUSE_DIR) -> SqlCatalog:
    WAREHOUSE_DIR.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "local", uri=f"sqlite:///{WAREHOUSE_DIR / 'catalog.db'}", warehouse=warehouse_dir.as_uri()
    )
