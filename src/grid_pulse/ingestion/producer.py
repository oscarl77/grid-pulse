import json

from confluent_kafka import Producer


def _on_delivery(err, msg) -> None:
    """Called by the client once the broker confirms a message."""
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()} partition {msg.partition()} offset {msg.offset()}")


def publish(producer: Producer, topic: str, key: str, envelope: dict) -> None:
    producer.produce(topic, key=key, value=json.dumps(envelope), on_delivery=_on_delivery)
    producer.flush()
