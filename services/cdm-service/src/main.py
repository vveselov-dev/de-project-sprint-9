import logging

import psycopg2

from settings import Settings
from cdm_loader import CDMLoader
from message_processor import MessageProcessor
from kafka_consumer import KafkaConsumerService


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(name)s - %(message)s"
)

logger = logging.getLogger(__name__)


def main():
    logger.info("Запуск CDM Service")

    connection = None
    cdm_loader = None

    try:
        # 1. Подключаемся к PostgreSQL.

        connection = psycopg2.connect(
            host=Settings.PG_HOST,
            port=Settings.PG_PORT,
            dbname=Settings.PG_DBNAME,
            user=Settings.PG_USERNAME,
            password=Settings.PG_PASSWORD
        )

        logger.info("Подключение к PostgreSQL установлено")

        # 2. Создаём загрузчик CDM.

        cdm_loader = CDMLoader(connection)

        # 3. Создаём процессор сообщений.

        message_processor = MessageProcessor(cdm_loader)

        # 4. Создаём Kafka Consumer.

        kafka_consumer = KafkaConsumerService(message_processor)

        # 5. Запускаем обработку сообщений.

        kafka_consumer.consume()

    except KeyboardInterrupt:
        logger.info("CDM Service остановлен")

    except Exception:
        logger.exception("Ошибка работы CDM Service")
        raise

    finally:
        # 6. Закрываем подключение к PostgreSQL.

        if cdm_loader is not None:
            cdm_loader.close()
        elif connection is not None:
            connection.close()


if __name__ == "__main__":
    main()
