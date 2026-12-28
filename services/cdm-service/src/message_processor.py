import logging

from cdm_loader import CDMLoader


logger = logging.getLogger(__name__)


class MessageProcessor:
    def __init__(self, cdm_loader: CDMLoader):
        self.cdm_loader = cdm_loader

    def process_message(self, message):
        """
        Проверяет сообщение и передаёт заказ в CDM Loader.
        """

        if not isinstance(message, dict):
            raise ValueError("Сообщение должно быть словарём")

        payload = message.get("payload")

        if not isinstance(payload, dict):
            raise ValueError("Отсутствует корректный payload")

        order_id = payload.get("id")
        status = payload.get("status", "")

        if order_id is None:
            raise ValueError("В сообщении отсутствует order_id")

        # Отменённые заказы не учитываем в CDM.

        if str(status).strip().upper() == "CANCELLED":
            logger.info(
                "Заказ %s отменён, пропускаем",
                order_id
            )
            return

        self.cdm_loader.process_order(message)
