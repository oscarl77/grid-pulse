import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime


@dataclass(frozen=True)
class RawMessage:
    topic: str
    partition: int
    offset: int
    value: bytes | None


def message_to_row(topic: str, partition: int, offset: int, value: bytes) -> dict:
    envelope = json.loads(value)
    fetched_at = datetime.fromisoformat(envelope["fetched_at"])
    if fetched_at.tzinfo is None:
        raise ValueError("fetched_at has no timezone")
    return {
        "kafka_topic": topic,
        "kafka_partition": partition,
        "kafka_offset": offset,
        "source": envelope["source"],
        "endpoint": envelope["endpoint"],
        "fetched_at": datetime.fromisoformat(envelope["fetched_at"]),
        "payload": json.dumps(envelope["payload"]),
    }


def split_messages(messages: list[RawMessage]) -> tuple[list[dict], list[dict]]:
    """Return (bronze_rows, dead_letter_rows)."""
    good, bad = [], []
    for m in messages:
        try:
            good.append(message_to_row(m.topic, m.partition, m.offset, m.value))
        except (json.JSONDecodeError, KeyError, ValueError, TypeError) as exc:
            bad.append(
                {
                    "kafka_topic": m.topic,
                    "kafka_partition": m.partition,
                    "kafka_offset": m.offset,
                    "error": f"{type(exc).__name__}: {exc}",
                    "raw_value": m.value,
                    "failed_at": datetime.now(UTC),
                }
            )
    return good, bad


def group_by_topic(rows: list[dict]) -> dict[str, list[dict]]:
    """Group bronze rows by their kafka_topic, keeping their order."""
    groups = defaultdict(list)
    for row in rows:
        groups[row["kafka_topic"]].append(row)
    return dict(groups)
