import json

from confluent_kafka import Producer

from grid_pulse.config import KAFKA_BOOTSTRAP_SERVERS, TOPIC_CARBON_NATIONAL
from grid_pulse.ingestion.carbon import build_envelope, fetch_national_intensity


def _on_delivery(err, msg) -> None:
    """Called by the client once the broker confirms a message."""
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()} partition {msg.partition()} offset {msg.offset()}")


def publish(topic: str, key: str, envelope: dict) -> None:
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    producer.produce(topic, key=key, value=json.dumps(envelope), on_delivery=_on_delivery)
    producer.flush()


if __name__ == "__main__":
    envelope = build_envelope(fetch_national_intensity())
    publish(TOPIC_CARBON_NATIONAL, "national", envelope)
