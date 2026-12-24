import time
import logging
import json

from lib.kafka_connect import KafkaConsumer, KafkaProducer
from lib.redis import RedisClient
from stg_loader.repository.stg_repository import StgRepository
from datetime import datetime
from logging import Logger


class StgMessageProcessor:
    def __init__(
            self,
            consumer: KafkaConsumer,
            producer: KafkaProducer,
            redis_client: RedisClient,
            stg_repository: StgRepository,
            batch_size: int,
            logger: logging.Logger
    ) -> None:
        self._consumer = consumer
        self._producer = producer
        self._redis = redis_client
        self._stg_repository = stg_repository
        self._batch_size = batch_size
        self._logger = logger

    # Функция, которая будет вызываться по расписанию.
    def run(self) -> None:
        start_time = time.perf_counter()
        processed_count = 0

        self._logger.info(
            f"STG processor started: "
            f"time={datetime.utcnow()}, "
            f"batch_size={self._batch_size}"
        )

        try:
            for i in range(self._batch_size):

                self._logger.info(
                    f"Waiting for Kafka message: "
                    f"batch_item={i + 1}/{self._batch_size}"
                )

                consume_start = time.perf_counter()

                message = self._consumer.consume()

                #Логирование информации о полученном сообщении
                consume_duration = time.perf_counter() - consume_start

                if message is None:
                    self._logger.info(
                        f"Kafka poll returned None: batch_item={i + 1}, "
                        f"wait_time={consume_duration:.2f}s. Stopping batch."
                    )
                    break

                if not isinstance(message, dict):
                    self._logger.error(
                        "Unexpected Kafka message type: %s, content=%s",
                        type(message).__name__,
                        repr(message)[:2000]
                    )
                    raise ValueError("Kafka message is not a dictionary")

                self._logger.info(
                    "Raw Kafka message: %s",
                    repr(message)[:2000]
                )

                self._logger.info(
                    "Kafka message keys: %s",
                    list(message.keys())
                )

                required_fields = {"object_id", "object_type", "sent_dttm", "payload"}

                if not required_fields.issubset(message.keys()):
                    self._logger.warning(
                        "Skipping non-order Kafka message. Missing fields: %s. Message: %s",
                        required_fields - message.keys(),
                        repr(message)[:2000]
                    )
                    continue
                #------------------
                
                object_id = message.get("object_id")
                object_type = message.get("object_type")

                self._logger.info(
                    f"Received Kafka message: "
                    f"object_id={object_id}, "
                    f"object_type={object_type}, "
                    f"consume_time={consume_duration:.2f}s"
                )

                try:
                    # 1. Сохранение исходного события в STG
                    self._logger.info(
                        f"Saving message to STG: object_id={object_id}"
                    )

                    stg_start = time.perf_counter()

                    self._stg_repository.order_events_insert(
                        object_id=object_id,
                        object_type=object_type,
                        sent_dttm=message["sent_dttm"],
                        payload=json.dumps(message["payload"])
                    )

                    stg_duration = time.perf_counter() - stg_start

                    self._logger.info(
                        f"Saved to STG: "
                        f"object_id={object_id}, "
                        f"duration={stg_duration:.2f}s"
                    )

                    # 2. Получение пользователя из Redis
                    user_id = message["payload"]["user"]["id"]

                    self._logger.info(
                        f"Loading user from Redis: user_id={user_id}"
                    )

                    redis_user_start = time.perf_counter()

                    user = self._redis.get(user_id)

                    redis_user_duration = (
                        time.perf_counter() - redis_user_start
                    )

                    if user is None:
                        raise ValueError(
                            f"User not found in Redis: user_id={user_id}"
                        )

                    self._logger.info(
                        f"User loaded from Redis: "
                        f"user_id={user_id}, "
                        f"duration={redis_user_duration:.2f}s"
                    )

                    # 3. Получение ресторана из Redis
                    restaurant_id = message["payload"]["restaurant"]["id"]

                    self._logger.info(
                        f"Loading restaurant from Redis: "
                        f"restaurant_id={restaurant_id}"
                    )

                    redis_restaurant_start = time.perf_counter()

                    restaurant = self._redis.get(restaurant_id)

                    redis_restaurant_duration = (
                        time.perf_counter() - redis_restaurant_start
                    )

                    if restaurant is None:
                        raise ValueError(
                            f"Restaurant not found in Redis: "
                            f"restaurant_id={restaurant_id}"
                        )

                    self._logger.info(
                        f"Restaurant loaded from Redis: "
                        f"restaurant_id={restaurant_id}, "
                        f"duration={redis_restaurant_duration:.2f}s"
                    )

                    # 4. Обогащение продуктов
                    products = []

                    self._logger.info(
                        f"Enriching products: "
                        f"object_id={object_id}, "
                        f"items_count={len(message['payload']['order_items'])}"
                    )

                    for item in message["payload"]["order_items"]:

                        product_id = item["id"]

                        self._logger.debug(
                            f"Searching product in restaurant menu: "
                            f"product_id={product_id}, "
                            f"restaurant_id={restaurant_id}"
                        )

                        product = next(
                            (
                                p for p in restaurant["menu"]
                                if p["_id"] == product_id
                            ),
                            None
                        )

                        if product is None:
                            raise ValueError(
                                f"Product not found in restaurant menu: "
                                f"product_id={product_id}, "
                                f"restaurant_id={restaurant_id}, "
                                f"object_id={object_id}"
                            )

                        products.append({
                            "id": item["id"],
                            "price": item["price"],
                            "quantity": item["quantity"],
                            "name": product["name"],
                            "category": product["category"]
                        })

                        self._logger.debug(
                            f"Product enriched: "
                            f"product_id={product_id}, "
                            f"object_id={object_id}"
                        )

                    self._logger.info(
                        f"Products enrichment completed: "
                        f"object_id={object_id}, "
                        f"products_count={len(products)}"
                    )

                    # 5. Формирование выходного сообщения
                    output_message = {
                        "object_id": object_id,
                        "object_type": object_type,
                        "payload": {
                            "id": object_id,
                            "date": message["payload"]["date"],
                            "cost": message["payload"]["cost"],
                            "payment": message["payload"]["payment"],
                            "status": message["payload"]["final_status"],
                            "restaurant": {
                                "id": restaurant_id,
                                "name": restaurant["name"]
                            },
                            "user": {
                                "id": user_id,
                                "name": user["name"]
                            },
                            "products": products
                        }
                    }

                    # 6. Отправка сообщения в Kafka
                    self._logger.info(
                        f"Sending enriched message to Kafka: "
                        f"object_id={object_id}, "
                        f"object_type={object_type}, "
                        f"products_count={len(products)}"
                    )

                    producer_start = time.perf_counter()

                    self._producer.produce(output_message)

                    producer_duration = (
                        time.perf_counter() - producer_start
                    )

                    self._logger.info(
                        f"Producer call completed: "
                        f"object_id={object_id}, "
                        f"duration={producer_duration:.2f}s"
                    )

                    processed_count += 1

                    self._logger.info(
                        f"Message processing completed: "
                        f"object_id={object_id}, "
                        f"processed_count={processed_count}"
                    )

                except Exception:
                    self._logger.exception(
                        f"Processing failed: "
                        f"object_id={object_id}, "
                        f"object_type={object_type}, "
                        f"batch_item={i + 1}"
                    )
                    raise

        except Exception:
            self._logger.exception(
                "STG processor job failed"
            )
            raise

        finally:
            total_duration = time.perf_counter() - start_time

            self._logger.info(
                f"STG processor finished: "
                f"processed_count={processed_count}, "
                f"total_duration={total_duration:.2f}s, "
                f"time={datetime.utcnow()}"
            )