import os
from pathlib import Path
from dotenv import load_dotenv


# Загружаем .env из корня CDM-сервиса
env_path = Path(__file__).resolve().parents[1] / ".env"
load_dotenv(env_path)


class Settings:
    # Kafka
    KAFKA_HOST = os.getenv("KAFKA_HOST")
    KAFKA_PORT = int(os.getenv("KAFKA_PORT", 9091))

    KAFKA_CONSUMER_USERNAME = os.getenv("KAFKA_CONSUMER_USERNAME")
    KAFKA_CONSUMER_PASSWORD = os.getenv("KAFKA_CONSUMER_PASSWORD")

    KAFKA_CONSUMER_GROUP = os.getenv(
        "KAFKA_CONSUMER_GROUP",
        "cdm-consumer-group-main"
    )

    KAFKA_DDS_SERVICE_ORDERS_TOPIC = os.getenv(
        "KAFKA_DDS_SERVICE_ORDERS_TOPIC",
        "dds-service-orders"
    )

    KAFKA_CA_PATH = os.getenv(
        "KAFKA_CA_PATH",
        "/crt/YandexInternalRootCA.crt"
    )

    # PostgreSQL
    PG_HOST = os.getenv("PG_HOST")
    PG_PORT = int(os.getenv("PG_PORT", 6432))
    PG_DBNAME = os.getenv("PG_DBNAME", "sprint9dwh")
    PG_USERNAME = os.getenv("PG_USERNAME")
    PG_PASSWORD = os.getenv("PG_PASSWORD")