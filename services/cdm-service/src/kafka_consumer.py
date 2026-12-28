import json
import logging

from confluent_kafka import Consumer, KafkaException

from settings import Settings


logger = logging.getLogger(__name__)


class KafkaConsumerService:
    def __init__(self, message_processor):
        self.message_processor = message_processor

        self.consumer = Consumer({
            "bootstrap.servers": (
                f"{Settings.KAFKA_HOST}:{Settings.KAFKA_PORT}"
            ),
            "security.protocol": "SASL_SSL",
            "sasl.mechanism": "SCRAM-SHA-512",
            "sasl.username": Settings.KAFKA_CONSUMER_USERNAME,
            "sasl.password": Settings.KAFKA_CONSUMER_PASSWORD,
            "ssl.ca.location": Settings.KAFKA_CA_PATH,
            "group.id": Settings.KAFKA_CONSUMER_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })

    def consume(self):
        topic = Settings.KAFKA_DDS_SERVICE_ORDERS_TOPIC

        self.consumer.subscribe([topic])

        logger.info(
            "Подписались на Kafka topic: %s",
            topic
        )

        try:
            while True:

                msg = self.consumer.poll(1.0)

                if msg is None:
                    continue

                if msg.error():
                    raise KafkaException(msg.error())

                try:
                    message = json.loads(
                        msg.value().decode("utf-8")
                    )

                    self.message_processor.process_message(message)

                    # Фиксируем offset только после успешной
                    # обработки сообщения.

                    self.consumer.commit(
                        message=msg,
                        asynchronous=False
                    )

                    logger.info(
                        "Сообщение обработано, offset=%s",
                        msg.offset()
                    )

                except Exception:
                    logger.exception(
                        "Ошибка обработки сообщения, offset=%s. "
                        "Остановка Consumer.",
                        msg.offset()
                    )

                    raise

        except KeyboardInterrupt:
            logger.info("Остановка Kafka Consumer")

        finally:
            self.consumer.close()
            logger.info("Kafka Consumer закрыт")
