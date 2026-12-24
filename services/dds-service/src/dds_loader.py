
import hashlib
import psycopg2

from settings import (
    PG_HOST,
    PG_PORT,
    PG_DATABASE,
    PG_USERNAME,
    PG_PASSWORD,
)


LOAD_SRC = "orders-system-kafka"


def get_connection():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DATABASE,
        user=PG_USERNAME,
        password=PG_PASSWORD,
    )


def get_hub_id(cursor, table, id_column, id_value, pk_column):
    cursor.execute(
        f"""
        INSERT INTO dds.{table} ({id_column}, load_dt, load_src)
        VALUES (%s, NOW(), %s)
        ON CONFLICT ({id_column}) DO NOTHING
        """,
        (id_value, LOAD_SRC),
    )

    inserted = cursor.rowcount == 1

    cursor.execute(
        f"""
        SELECT {pk_column}
        FROM dds.{table}
        WHERE {id_column} = %s
        """,
        (id_value,),
    )

    return cursor.fetchone()[0], inserted


def insert_link(cursor, table, left_column, left_id, right_column, right_id):
    cursor.execute(
        f"""
        INSERT INTO dds.{table}
            ({left_column}, {right_column}, load_dt, load_src)
        VALUES (%s, %s, NOW(), %s)
        ON CONFLICT ({left_column}, {right_column}) DO NOTHING
        """,
        (left_id, right_id, LOAD_SRC),
    )

    return cursor.rowcount == 1


def insert_satellite_if_changed(
    cursor,
    table,
    hub_column,
    hub_id,
    attributes,
    hashdiff_column,
):
    columns = list(attributes.keys())
    values = list(attributes.values())

    cursor.execute(
        f"""
        SELECT {", ".join(columns)}
        FROM dds.{table}
        WHERE {hub_column} = %s
        ORDER BY load_dt DESC
        LIMIT 1
        """,
        (hub_id,),
    )

    current = cursor.fetchone()

    if current is not None and tuple(values) == tuple(current):
        return False

    hashdiff_source = "|".join(
        str(value) for value in values
    )

    hashdiff = hashlib.md5(
        hashdiff_source.encode("utf-8")
    ).hexdigest()

    insert_columns = (
        [hub_column]
        + columns
        + ["load_dt", "load_src", hashdiff_column]
    )

    placeholders = ", ".join(
        ["%s"] * (len(attributes) + 1)
        + ["NOW()", "%s", "%s"]
    )

    cursor.execute(
        f"""
        INSERT INTO dds.{table}
            ({", ".join(insert_columns)})
        VALUES ({placeholders})
        """,
        [hub_id] + values + [LOAD_SRC, hashdiff],
    )

    return True


def load_order_to_dds(order):
    stats = {
        "hubs_inserted": 0,
        "hubs_existing": 0,
        "links_inserted": 0,
        "links_existing": 0,
        "satellites_inserted": 0,
        "satellites_skipped": 0,
    }

    payload = order["payload"]

    order_id = int(payload["id"])
    order_dt = payload["date"]

    user = payload["user"]
    restaurant = payload["restaurant"]
    products = payload["products"]

    conn = get_connection()

    try:
        with conn:
            with conn.cursor() as cursor:

                # ------------------------
                # HUB: ORDER
                # ------------------------

                cursor.execute(
                    """
                    INSERT INTO dds.h_order
                        (order_id, order_dt, load_dt, load_src)
                    VALUES (%s, %s, NOW(), %s)
                    ON CONFLICT (order_id) DO NOTHING
                    """,
                    (order_id, order_dt, LOAD_SRC),
                )

                order_inserted = cursor.rowcount == 1

                if order_inserted:
                    stats["hubs_inserted"] += 1
                else:
                    stats["hubs_existing"] += 1

                cursor.execute(
                    """
                    SELECT h_order_pk
                    FROM dds.h_order
                    WHERE order_id = %s
                    """,
                    (order_id,),
                )

                h_order_pk = cursor.fetchone()[0]

                # ------------------------
                # HUB: USER
                # ------------------------

                h_user_pk, user_inserted = get_hub_id(
                    cursor,
                    "h_user",
                    "user_id",
                    str(user["id"]),
                    "h_user_pk",
                )

                if user_inserted:
                    stats["hubs_inserted"] += 1
                else:
                    stats["hubs_existing"] += 1

                # ------------------------
                # HUB: RESTAURANT
                # ------------------------

                h_restaurant_pk, restaurant_inserted = get_hub_id(
                    cursor,
                    "h_restaurant",
                    "restaurant_id",
                    str(restaurant["id"]),
                    "h_restaurant_pk",
                )

                if restaurant_inserted:
                    stats["hubs_inserted"] += 1
                else:
                    stats["hubs_existing"] += 1

                # ------------------------
                # LINK: ORDER - USER
                # ------------------------

                link_inserted = insert_link(
                    cursor,
                    "l_order_user",
                    "h_order_pk",
                    h_order_pk,
                    "h_user_pk",
                    h_user_pk,
                )

                if link_inserted:
                    stats["links_inserted"] += 1
                else:
                    stats["links_existing"] += 1

                # ------------------------
                # SATELLITE: RESTAURANT
                # ------------------------

                satellite_inserted = insert_satellite_if_changed(
                    cursor,
                    "s_restaurant_names",
                    "h_restaurant_pk",
                    h_restaurant_pk,
                    {"name": restaurant["name"]},
                    "hk_restaurant_names_hashdiff",
                )

                if satellite_inserted:
                    stats["satellites_inserted"] += 1
                else:
                    stats["satellites_skipped"] += 1

                # ------------------------
                # SATELLITE: ORDER COST
                # ------------------------

                satellite_inserted = insert_satellite_if_changed(
                    cursor,
                    "s_order_cost",
                    "h_order_pk",
                    h_order_pk,
                    {
                        "cost": payload["cost"],
                        "payment": payload["payment"],
                    },
                    "hk_order_cost_hashdiff",
                )

                if satellite_inserted:
                    stats["satellites_inserted"] += 1
                else:
                    stats["satellites_skipped"] += 1

                # ------------------------
                # SATELLITE: ORDER STATUS
                # ------------------------

                satellite_inserted = insert_satellite_if_changed(
                    cursor,
                    "s_order_status",
                    "h_order_pk",
                    h_order_pk,
                    {"status": payload["status"]},
                    "hk_order_status_hashdiff",
                )

                if satellite_inserted:
                    stats["satellites_inserted"] += 1
                else:
                    stats["satellites_skipped"] += 1

                # ------------------------
                # PRODUCTS
                # ------------------------

                for product in products:

                    # HUB: PRODUCT

                    h_product_pk, product_inserted = get_hub_id(
                        cursor,
                        "h_product",
                        "product_id",
                        str(product["id"]),
                        "h_product_pk",
                    )

                    if product_inserted:
                        stats["hubs_inserted"] += 1
                    else:
                        stats["hubs_existing"] += 1

                    # LINK: ORDER - PRODUCT

                    link_inserted = insert_link(
                        cursor,
                        "l_order_product",
                        "h_order_pk",
                        h_order_pk,
                        "h_product_pk",
                        h_product_pk,
                    )

                    if link_inserted:
                        stats["links_inserted"] += 1
                    else:
                        stats["links_existing"] += 1

                    # SATELLITE: PRODUCT NAME

                    satellite_inserted = insert_satellite_if_changed(
                        cursor,
                        "s_product_names",
                        "h_product_pk",
                        h_product_pk,
                        {"name": product["name"]},
                        "hk_product_names_hashdiff",
                    )

                    if satellite_inserted:
                        stats["satellites_inserted"] += 1
                    else:
                        stats["satellites_skipped"] += 1

                    # HUB: CATEGORY

                    h_category_pk, category_inserted = get_hub_id(
                        cursor,
                        "h_category",
                        "category_name",
                        product["category"],
                        "h_category_pk",
                    )

                    if category_inserted:
                        stats["hubs_inserted"] += 1
                    else:
                        stats["hubs_existing"] += 1

                    # LINK: PRODUCT - CATEGORY

                    link_inserted = insert_link(
                        cursor,
                        "l_product_category",
                        "h_product_pk",
                        h_product_pk,
                        "h_category_pk",
                        h_category_pk,
                    )

                    if link_inserted:
                        stats["links_inserted"] += 1
                    else:
                        stats["links_existing"] += 1

                    # LINK: PRODUCT - RESTAURANT

                    link_inserted = insert_link(
                        cursor,
                        "l_product_restaurant",
                        "h_product_pk",
                        h_product_pk,
                        "h_restaurant_pk",
                        h_restaurant_pk,
                    )

                    if link_inserted:
                        stats["links_inserted"] += 1
                    else:
                        stats["links_existing"] += 1

        # Выполняется после успешного commit PostgreSQL

        print(
            f"Order {order_id} | "
            f"Hubs: +{stats['hubs_inserted']} / existing: {stats['hubs_existing']} | "
            f"Links: +{stats['links_inserted']} / existing: {stats['links_existing']} | "
            f"Satellites: +{stats['satellites_inserted']} / skipped: {stats['satellites_skipped']}"
        )

        return stats

    finally:
        conn.close()
