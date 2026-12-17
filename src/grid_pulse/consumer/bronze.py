import json
from datetime import datetime


def message_to_row(topic: str, partition: int, offset: int, value: bytes) -> dict:
    envelope = json.loads(value)
    return {
        "kafka_topic": topic,
        "kafka_partition": partition,
        "kafka_offset": offset,
        "source": envelope["source"],
        "endpoint": envelope["endpoint"],
        "fetched_at": datetime.fromisoformat(envelope["fetched_at"]),
        "payload": json.dumps(envelope["payload"]),
    }
