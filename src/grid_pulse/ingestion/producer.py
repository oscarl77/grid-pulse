import json
import logging

from confluent_kafka import Producer

logger = logging.getLogger(__name__)


def _on_delivery(err, msg) -> None:
    """Called by the client once the broker confirms a message."""
    if err is not None:
        logger.error(f"Delivery failed: {err}")
    else:
        logger.info(f"Delivered to {msg.topic()} partition {msg.partition()} offset {msg.offset()}")


def publish(producer: Producer, topic: str, key: str, envelope: dict) -> None:
    """Qeue one envelope for sending to Redpanda.

    Args:
        producer (Producer): Shared Kafka producer. The caller is responsible for
            flush().
        topic (str): Name of the log to append to e.g. "carbon.national.raw".
        key (str): Messages with the same key go to the same partition, so they
            stay in order.
        envelope (dict): The message dict (source, endpoint, fetched_at,
            payload), serialised to JSON here.
    """
    producer.produce(topic, key=key, value=json.dumps(envelope), on_delivery=_on_delivery)
    producer.flush()
