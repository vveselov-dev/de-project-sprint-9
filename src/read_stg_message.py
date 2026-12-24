
import json
import os
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer
from dotenv import load_dotenv


# Загружаем переменные из корневого .env
repo_root = Path(__file__).resolve().parent.parent
load_dotenv(repo_root / ".env")

# Настройки Kafka
params = {
    "bootstrap.servers": f'{os.getenv("KAFKA_HOST")}:{os.getenv("KAFKA_PORT")}',
    "security.protocol": "SASL_SSL",
    "ssl.ca.location": r"C:\Users\user\.kafka\YandexInternalRootCA.crt",
    "sasl.mechanism": "SCRAM-SHA-512",
    "sasl.username": os.getenv("KAFKA_CONSUMER_USERNAME"),
    "sasl.password": os.getenv("KAFKA_CONSUMER_PASSWORD"),

    # Отдельная временная группа — не затрагиваем STG
    "group.id": f"debug-stg-reader-{uuid4()}",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}

topic = os.getenv("KAFKA_STG_SERVICE_ORDERS_TOPIC", "stg-service-orders")

consumer = Consumer(params)

try:
    consumer.subscribe([topic])

    print(f"Читаем топик: {topic}")
    print("Ожидаем сообщение...")

    while True:
        msg = consumer.poll(timeout=10)

        if msg is None:
            print("Сообщений пока нет. Ожидание...")
            continue

        if msg.error():
            print(f"Ошибка Kafka: {msg.error()}")
            continue

        raw_message = msg.value().decode("utf-8")
        data = json.loads(raw_message)

        print("\nПолучено сообщение:")
        print(json.dumps(data, indent=4, ensure_ascii=False))

        break

finally:
    consumer.close()
