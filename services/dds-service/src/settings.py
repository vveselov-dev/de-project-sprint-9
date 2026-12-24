
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")


# Kafka
KAFKA_HOST = os.getenv("KAFKA_HOST")
KAFKA_PORT = os.getenv("KAFKA_PORT", "9091")

KAFKA_USERNAME = os.getenv("KAFKA_CONSUMER_USERNAME")
KAFKA_PASSWORD = os.getenv("KAFKA_CONSUMER_PASSWORD")

KAFKA_INPUT_TOPIC = os.getenv(
    "KAFKA_STG_SERVICE_ORDERS_TOPIC",
    "stg-service-orders",
)

KAFKA_OUTPUT_TOPIC = os.getenv(
    "KAFKA_DDS_SERVICE_ORDERS_TOPIC",
    "dds-service-orders",
)

KAFKA_GROUP_ID = os.getenv(
    "KAFKA_CONSUMER_GROUP",
    "dds-consumer-group",
)

KAFKA_CA_PATH = os.getenv(
    "KAFKA_CA_PATH",
    "/crt/YandexInternalRootCA.crt",
)


# PostgreSQL
PG_HOST = os.getenv("PG_HOST")
PG_PORT = os.getenv("PG_PORT", "6432")
PG_DATABASE = os.getenv("PG_DATABASE", "sprint9dwh")
PG_USERNAME = os.getenv("PG_USERNAME")
PG_PASSWORD = os.getenv("PG_PASSWORD")
