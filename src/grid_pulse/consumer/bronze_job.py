import logging

from confluent_kafka import Consumer

from grid_pulse.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_CARBON_NATIONAL,
    TOPIC_CARBON_REGIONAL,
    TOPIC_ELEXON_FUELHH,
)
from grid_pulse.consumer.bronze import RawMessage, group_by_topic, split_messages
from grid_pulse.lakehouse.tables import (
    get_bronze_carbon_table,
    get_bronze_elexon_table,
    get_dead_letter_table,
)
from grid_pulse.lakehouse.writer import write_batch

logger = logging.getLogger(__name__)


def run() -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "bronze-writer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    carbon = get_bronze_carbon_table()
    tables = {
        TOPIC_CARBON_NATIONAL: carbon,
        TOPIC_CARBON_REGIONAL: carbon,
        TOPIC_ELEXON_FUELHH: get_bronze_elexon_table(),
    }
    consumer.subscribe(list(tables))
    dead_letter = get_dead_letter_table()
    try:
        while True:
            messages = consumer.consume(num_messages=100, timeout=5)
            if not messages:
                continue
            raw = [
                RawMessage(m.topic(), m.partition(), m.offset(), m.value())
                for m in messages
                if m.error() is None
            ]
            if not raw:
                continue
            good, bad = split_messages(raw)
            for topic, rows in group_by_topic(good).items():
                write_batch(tables[topic], rows)
            write_batch(dead_letter, bad)
            consumer.commit(asynchronous=False)
            logger.info("Wrote %d rows, %d dead letters", len(good), len(bad))
    except KeyboardInterrupt:
        logger.info("Shutting down")
    finally:
        consumer.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run()
