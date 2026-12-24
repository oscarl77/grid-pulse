import logging
from datetime import UTC, datetime, timedelta

from pyiceberg.catalog import Catalog
from pyiceberg.expressions import AlwaysTrue, GreaterThanOrEqual

from grid_pulse.config import TOPIC_CARBON_NATIONAL, TOPIC_CARBON_REGIONAL, TOPIC_ELEXON_FUELHH
from grid_pulse.consumer.silver import (
    latest_fuelhh,
    latest_per_period,
    parse_fuelhh,
    parse_national,
    parse_regional,
)
from grid_pulse.lakehouse.tables import (
    get_bronze_carbon_table,
    get_bronze_elexon_table,
    get_silver_fuelhh_table,
    get_silver_national_table,
    get_silver_regional_table,
)
from grid_pulse.lakehouse.writer import upsert_batch

logger = logging.getLogger(__name__)


def build_silver(catalog: Catalog | None = None, since: datetime | None = None) -> None:
    """Rebuild the silver tables from bronze rows fetched at or after 'since'.
    With no 'since', rebuild from all of bronze."""
    targets = {
        TOPIC_CARBON_NATIONAL: (
            parse_national,
            latest_per_period,
            get_silver_national_table(catalog),
        ),
        TOPIC_CARBON_REGIONAL: (
            parse_regional,
            latest_per_period,
            get_silver_regional_table(catalog),
        ),
        TOPIC_ELEXON_FUELHH: (parse_fuelhh, latest_fuelhh, get_silver_fuelhh_table(catalog)),
    }
    parsed = {topic: [] for topic in targets}
    row_filter = AlwaysTrue()
    if since is not None:
        row_filter = GreaterThanOrEqual("fetched_at", since.isoformat())
    bronze_rows = []
    for source in (get_bronze_carbon_table(catalog), get_bronze_elexon_table(catalog)):
        bronze_rows.extend(source.scan(row_filter=row_filter).to_arrow().to_pylist())
    for row in bronze_rows:
        parse, _, _ = targets[row["kafka_topic"]]
        try:
            parsed_row = parse(row)
        except (KeyError, TypeError, ValueError):
            logger.warning(
                f"Error parsing topic: {row['kafka_topic']}, offset: {row['kafka_offset']}.",
                exc_info=True,
            )
            continue
        parsed[row["kafka_topic"]].extend(parsed_row)

    for topic, (_, dedupe, table) in targets.items():
        latest = dedupe(parsed[topic])
        inserted, updated = upsert_batch(table, latest)
        logger.info(
            "%s: %d rows inserted, %d updated",
            ".".join(table.name()),
            inserted,
            updated,
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    build_silver(since=datetime.now(UTC) - timedelta(hours=48))
