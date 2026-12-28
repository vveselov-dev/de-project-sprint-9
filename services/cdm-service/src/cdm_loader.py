import logging

from psycopg2.extras import RealDictCursor


logger = logging.getLogger(__name__)


class CDMLoader:
    def __init__(self, connection):
        self.conn = connection

    def process_order(self, message):
        """
        Обрабатывает заказ из DDS Kafka.

        Регистрация заказа и обновление CDM-витрин выполняются
        в одной транзакции.

        Повторно полученные заказы не увеличивают счётчики.
        """

        # 1. Проверяем структуру сообщения.

        if not isinstance(message, dict):
            raise ValueError("Сообщение должно быть словарём")

        payload = message.get("payload")

        if not isinstance(payload, dict):
            raise ValueError("Отсутствует корректный payload")

        order_id = payload.get("id")

        user = payload.get("user")

        if not isinstance(user, dict):
            raise ValueError("Отсутствует корректный user")

        user_source_id = user.get("id")

        products = payload.get("products", [])

        if order_id is None or user_source_id is None:
            raise ValueError(
                "В сообщении отсутствует order_id или user_id"
            )

        if not isinstance(products, list):
            raise ValueError("Поле products должно быть списком")

        # 2. Собираем уникальные продукты заказа.
        # Повтор одного продукта внутри заказа не должен
        # увеличивать order_cnt несколько раз.

        unique_products = {}

        for product in products:

            if not isinstance(product, dict):
                raise ValueError(
                    "Элемент products должен быть словарём"
                )

            product_source_id = product.get("id")
            product_name = product.get("name")
            category_name = product.get("category")

            if product_source_id is None:
                raise ValueError(
                    "У продукта отсутствует id"
                )

            if not product_name:
                raise ValueError(
                    f"У продукта {product_source_id} отсутствует name"
                )

            product_source_id = str(product_source_id)

            if category_name is not None and not isinstance(
                category_name, str
            ):
                raise ValueError(
                    f"Некорректная категория продукта {product_source_id}"
                )

            # Проверяем, что один продукт не пришёл
            # с разными названиями или категориями.

            if product_source_id in unique_products:

                existing_product = unique_products[product_source_id]

                if (
                    existing_product["name"] != product_name
                    or existing_product["category"] != category_name
                ):
                    raise ValueError(
                        f"Противоречивые данные продукта {product_source_id}"
                    )

            else:
                unique_products[product_source_id] = {
                    "name": product_name,
                    "category": category_name
                }

        try:

            with self.conn.cursor(
                cursor_factory=RealDictCursor
            ) as cursor:

                # 3. Регистрируем заказ.
                # Если заказ уже обработан, RETURNING не вернёт строку.

                cursor.execute(
                    """
                    INSERT INTO cdm.processed_orders (order_id)
                    VALUES (%s)
                    ON CONFLICT (order_id) DO NOTHING
                    RETURNING order_id;
                    """,
                    (order_id,)
                )

                registered_order = cursor.fetchone()

                if registered_order is None:

                    logger.info(
                        "Заказ %s уже обработан, пропускаем",
                        order_id
                    )

                    self.conn.commit()
                    return

                # 4. Получаем UUID пользователя из DDS.

                cursor.execute(
                    """
                    SELECT h_user_pk
                    FROM dds.h_user
                    WHERE user_id = %s;
                    """,
                    (str(user_source_id),)
                )

                user_row = cursor.fetchone()

                if user_row is None:
                    raise ValueError(
                        f"Пользователь {user_source_id} не найден в DDS"
                    )

                user_id = user_row["h_user_pk"]

                # 5. Обновляем продуктовую витрину.

                for product_source_id, product_data in unique_products.items():

                    cursor.execute(
                        """
                        SELECT h_product_pk
                        FROM dds.h_product
                        WHERE product_id = %s;
                        """,
                        (product_source_id,)
                    )

                    product_row = cursor.fetchone()

                    if product_row is None:
                        raise ValueError(
                            f"Продукт {product_source_id} не найден в DDS"
                        )

                    product_id = product_row["h_product_pk"]

                    product_name = product_data["name"]

                    cursor.execute(
                        """
                        INSERT INTO cdm.user_product_counters (
                            user_id,
                            product_id,
                            product_name,
                            order_cnt
                        )
                        VALUES (%s, %s, %s, 1)

                        ON CONFLICT (user_id, product_id)
                        DO UPDATE SET
                            product_name = EXCLUDED.product_name,
                            order_cnt =
                                cdm.user_product_counters.order_cnt + 1;
                        """,
                        (
                            user_id,
                            product_id,
                            product_name
                        )
                    )

                # 6. Собираем уникальные категории заказа.

                unique_categories = set()

                for product_data in unique_products.values():

                    category_name = product_data["category"]

                    if category_name:
                        unique_categories.add(category_name)

                # 7. Обновляем категорийную витрину.

                for category_name in unique_categories:

                    cursor.execute(
                        """
                        SELECT h_category_pk
                        FROM dds.h_category
                        WHERE category_name = %s;
                        """,
                        (category_name,)
                    )

                    category_row = cursor.fetchone()

                    if category_row is None:
                        raise ValueError(
                            f"Категория {category_name} не найдена в DDS"
                        )

                    category_id = category_row["h_category_pk"]

                    cursor.execute(
                        """
                        INSERT INTO cdm.user_category_counters (
                            user_id,
                            category_id,
                            category_name,
                            order_cnt
                        )
                        VALUES (%s, %s, %s, 1)

                        ON CONFLICT (user_id, category_id)
                        DO UPDATE SET
                            order_cnt =
                                cdm.user_category_counters.order_cnt + 1;
                        """,
                        (
                            user_id,
                            category_id,
                            category_name
                        )
                    )

            # 8. Фиксируем транзакцию.
            # Регистрация заказа и обе витрины сохраняются вместе.

            self.conn.commit()

            logger.info(
                "Заказ %s обработан. Пользователь %s, "
                "продуктов %s, категорий %s",
                order_id,
                user_source_id,
                len(unique_products),
                len(unique_categories)
            )

        except Exception:

            self.conn.rollback()

            logger.exception(
                "Ошибка обработки заказа %s",
                order_id
            )

            raise

    def close(self):
        """
        Закрывает подключение к PostgreSQL.
        """

        if self.conn is not None:
            self.conn.close()

            logger.info(
                "Подключение к PostgreSQL закрыто"
            )

