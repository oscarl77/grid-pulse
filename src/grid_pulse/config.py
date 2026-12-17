import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC_CARBON_NATIONAL = "carbon.national.raw"
TOPIC_CARBON_REGIONAL = "carbon.regional.raw"
