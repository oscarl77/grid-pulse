from pyiceberg.schema import Schema
from pyiceberg.types import (
    BinaryType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

BRONZE_CARBON_RAW = Schema(
    NestedField(1, "kafka_topic", StringType(), required=True),
    NestedField(2, "kafka_partition", IntegerType(), required=True),
    NestedField(3, "kafka_offset", IntegerType(), required=True),
    NestedField(4, "source", StringType(), required=True),
    NestedField(5, "endpoint", StringType(), required=True),
    NestedField(6, "fetched_at", TimestamptzType(), required=True),
    NestedField(7, "payload", StringType(), required=True),
)

BRONZE_CARBON_DEAD_LETTER = Schema(
    NestedField(1, "kafka_topic", StringType(), required=True),
    NestedField(2, "kafka_partition", IntegerType(), required=True),
    NestedField(3, "kafka_offset", LongType(), required=True),
    NestedField(4, "error", StringType(), required=True),
    NestedField(5, "raw_value", BinaryType(), required=False),
    NestedField(6, "failed_at", TimestamptzType(), required=True),
)
