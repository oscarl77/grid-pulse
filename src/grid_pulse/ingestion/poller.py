import logging
import time

from confluent_kafka import Producer

from grid_pulse.config import KAFKA_BOOTSTRAP_SERVERS, TOPIC_CARBON_NATIONAL, TOPIC_CARBON_REGIONAL
from grid_pulse.ingestion.carbon import (
    fetch_national_intensity,
    fetch_regional_intensity,
)
from grid_pulse.ingestion.envelope import build_envelope
from grid_pulse.ingestion.producer import publish

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = 300  # To be revised


def poll_once(producer: Producer) -> None:
    """One cycle: fetch both endpoints and publish each envelope."""
    source = "carbonintensity"
    national_envelope = build_envelope(source, "/intensity", fetch_national_intensity())
    publish(producer, TOPIC_CARBON_NATIONAL, "national", national_envelope)
    regional_envelope = build_envelope(source, "/regional", fetch_regional_intensity())
    publish(producer, TOPIC_CARBON_REGIONAL, "regional", regional_envelope)


def run() -> None:
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    try:
        while True:
            try:
                poll_once(producer)
                remaining = producer.flush(30)
                if remaining:
                    raise RuntimeError(f"{remaining} messages undelivered after 30s")
            except Exception:
                logger.exception("Poll cycle failed")
            time.sleep(POLL_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        logger.info("Shutting down")
    finally:
        producer.flush()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run()
