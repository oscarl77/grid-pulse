from pyiceberg.schema import Schema
from pyiceberg.types import (
    BinaryType,
    DateType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

BRONZE_RAW = Schema(
    NestedField(1, "kafka_topic", StringType(), required=True),
    NestedField(2, "kafka_partition", IntegerType(), required=True),
    NestedField(3, "kafka_offset", LongType(), required=True),
    NestedField(4, "source", StringType(), required=True),
    NestedField(5, "endpoint", StringType(), required=True),
    NestedField(6, "fetched_at", TimestamptzType(), required=True),
    NestedField(7, "payload", StringType(), required=True),
)

BRONZE_DEAD_LETTER = Schema(
    NestedField(1, "kafka_topic", StringType(), required=True),
    NestedField(2, "kafka_partition", IntegerType(), required=True),
    NestedField(3, "kafka_offset", LongType(), required=True),
    NestedField(4, "error", StringType(), required=True),
    NestedField(5, "raw_value", BinaryType(), required=False),
    NestedField(6, "failed_at", TimestamptzType(), required=True),
)

SILVER_CARBON_NATIONAL = Schema(
    NestedField(1, "kafka_topic", StringType(), required=True),
    NestedField(2, "kafka_partition", IntegerType(), required=True),
    NestedField(3, "kafka_offset", LongType(), required=True),
    NestedField(4, "fetched_at", TimestamptzType(), required=True),
    NestedField(5, "period_from", TimestamptzType(), required=True),
    NestedField(6, "period_to", TimestamptzType(), required=True),
    NestedField(7, "settlement_date", DateType(), required=True),
    NestedField(8, "settlement_period", IntegerType(), required=True),
    NestedField(9, "forecast", IntegerType(), required=True),
    NestedField(10, "intensity_index", StringType(), required=True),
    NestedField(11, "actual", IntegerType(), required=False),
    identifier_field_ids=[5],
)

SILVER_CARBON_REGIONAL = Schema(
    NestedField(1, "kafka_topic", StringType(), required=True),
    NestedField(2, "kafka_partition", IntegerType(), required=True),
    NestedField(3, "kafka_offset", LongType(), required=True),
    NestedField(4, "fetched_at", TimestamptzType(), required=True),
    NestedField(5, "period_from", TimestamptzType(), required=True),
    NestedField(6, "period_to", TimestamptzType(), required=True),
    NestedField(7, "settlement_date", DateType(), required=True),
    NestedField(8, "settlement_period", IntegerType(), required=True),
    NestedField(9, "region_id", IntegerType(), required=True),
    NestedField(10, "region_name", StringType(), required=True),
    NestedField(11, "forecast", IntegerType(), required=True),
    NestedField(12, "intensity_index", StringType(), required=True),
    identifier_field_ids=[5, 9],
)

SILVER_FUELHH = Schema(
    NestedField(1, "kafka_topic", StringType(), required=True),
    NestedField(2, "kafka_partition", IntegerType(), required=True),
    NestedField(3, "kafka_offset", LongType(), required=True),
    NestedField(4, "fetched_at", TimestamptzType(), required=True),
    NestedField(5, "period_from", TimestamptzType(), required=True),
    NestedField(6, "period_to", TimestamptzType(), required=True),
    NestedField(7, "publish_time", TimestamptzType(), required=True),
    NestedField(8, "settlement_date", DateType(), required=True),
    NestedField(9, "settlement_period", IntegerType(), required=True),
    NestedField(10, "fuel_type", StringType(), required=True),
    NestedField(11, "generation_mw", IntegerType(), required=True),
    identifier_field_ids=[8, 9, 10],
)
