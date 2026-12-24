
from confluent_kafka import Consumer

from settings import (
    KAFKA_HOST,
    KAFKA_PORT,
    KAFKA_USERNAME,
    KAFKA_PASSWORD,
    KAFKA_GROUP_ID,
    KAFKA_CA_PATH,
    KAFKA_INPUT_TOPIC,
)


def create_consumer():
    config = {
        "bootstrap.servers": f"{KAFKA_HOST}:{KAFKA_PORT}",
        "security.protocol": "SASL_SSL",
        "ssl.ca.location": KAFKA_CA_PATH,
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": KAFKA_USERNAME,
        "sasl.password": KAFKA_PASSWORD,
        "group.id": KAFKA_GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }

    consumer = Consumer(config)
    consumer.subscribe([KAFKA_INPUT_TOPIC])

    return consumer
