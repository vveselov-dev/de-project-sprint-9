
import json

from confluent_kafka import Producer

from settings import (
    KAFKA_HOST,
    KAFKA_PORT,
    KAFKA_USERNAME,
    KAFKA_PASSWORD,
    KAFKA_CA_PATH,
)


def create_producer():
    config = {
        "bootstrap.servers": f"{KAFKA_HOST}:{KAFKA_PORT}",
        "security.protocol": "SASL_SSL",
        "ssl.ca.location": KAFKA_CA_PATH,
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": KAFKA_USERNAME,
        "sasl.password": KAFKA_PASSWORD,
    }

    return Producer(config)


def publish_order(producer, order):
    producer.produce(
        topic="dds-service-orders",
        key=str(order["object_id"]),
        value=json.dumps(order, ensure_ascii=False),
    )

    producer.flush()
