
import json

from dds_loader import load_order_to_dds
from kafka_producer import publish_order


def process_message(message, producer):
    data = json.loads(message.value().decode("utf-8"))

    required_fields = {
        "object_id",
        "object_type",
        "payload",
    }

    if not required_fields.issubset(data):
        raise ValueError(
            f"Invalid message structure: {data.keys()}"
        )

    if data["object_type"] != "order":
        print(f"Skipping unsupported object: {data['object_type']}")
        return

    payload = data["payload"]

    if not payload.get("user"):
        raise ValueError("Missing user in order payload")

    if not payload.get("restaurant"):
        raise ValueError("Missing restaurant in order payload")

    if not payload.get("products"):
        raise ValueError("Missing products in order payload")

    # Сначала пишем в PostgreSQL
    load_order_to_dds(data)

    # После успешной загрузки публикуем для CDM
    publish_order(producer, data)

    print(f"Order {data['object_id']} loaded into DDS")
