
BEGIN;

-- 1. Сохраняем входное сообщение во временную таблицу
CREATE TEMP TABLE tmp_order ON COMMIT DROP AS
SELECT
    (payload->>'id')::INT AS order_id,
    (payload->>'date')::TIMESTAMP AS order_dt,
    (payload->>'cost')::DECIMAL(19,5) AS cost,
    (payload->>'payment')::DECIMAL(19,5) AS payment,
    payload->>'status' AS status,
    payload->'user'->>'id' AS user_id,
    payload->'user'->>'name' AS username,
    payload->'restaurant'->>'id' AS restaurant_id,
    payload->'restaurant'->>'name' AS restaurant_name,
    payload->'products' AS products
FROM (
    SELECT '{
        "id": 11580591,
        "date": "2026-12-11 10:32:13",
        "cost": 2160,
        "payment": 2160,
        "status": "CLOSED",
        "restaurant": {
            "id": "626a81cfefa404208fe9abae",
            "name": "Кофейня №1"
        },
        "user": {
            "id": "626a81ce9a8cd1920641e25a",
            "name": "тов. Васильев Всеволод Жоресович"
        },
        "products": [
            {
                "id": "6276e8cd0cf48b4cded00878",
                "price": 180,
                "quantity": 4,
                "name": "РОЛЛ С ТОФУ И ВЯЛЕНЫМИ ТОМАТАМИ",
                "category": "Выпечка"
            },
            {
                "id": "6276e8cd0cf48b4cded0087d",
                "price": 180,
                "quantity": 5,
                "name": "СЭНДВИЧ НА КРУАССАНЕ КУРИЦА",
                "category": "Выпечка"
            },
            {
                "id": "6276e8cd0cf48b4cded00880",
                "price": 180,
                "quantity": 3,
                "name": "СЭНДВИЧ С КУРИЦЕЙ И ПЕСТО",
                "category": "Выпечка"
            }
        ]
    }'::JSONB AS payload
) src;


-- 2. Разворачиваем массив продуктов
CREATE TEMP TABLE tmp_products ON COMMIT DROP AS
SELECT
    p->>'id' AS product_id,
    p->>'name' AS product_name,
    p->>'category' AS category_name,
    (p->>'price')::DECIMAL(19,5) AS price,
    (p->>'quantity')::INT AS quantity
FROM tmp_order o
CROSS JOIN LATERAL jsonb_array_elements(o.products) p;


-- 3. Hubs

INSERT INTO dds.h_user (user_id)
SELECT user_id
FROM tmp_order
ON CONFLICT (user_id) DO NOTHING;


INSERT INTO dds.h_restaurant (restaurant_id)
SELECT restaurant_id
FROM tmp_order
ON CONFLICT (restaurant_id) DO NOTHING;


INSERT INTO dds.h_order (order_id, order_dt)
SELECT order_id, order_dt
FROM tmp_order
ON CONFLICT (order_id) DO NOTHING;


INSERT INTO dds.h_product (product_id)
SELECT DISTINCT product_id
FROM tmp_products
ON CONFLICT (product_id) DO NOTHING;


INSERT INTO dds.h_category (category_name)
SELECT DISTINCT category_name
FROM tmp_products
ON CONFLICT (category_name) DO NOTHING;


-- 4. Links

INSERT INTO dds.l_order_user (h_order_pk, h_user_pk)
SELECT o.h_order_pk, u.h_user_pk
FROM tmp_order src
JOIN dds.h_order o ON o.order_id = src.order_id
JOIN dds.h_user u ON u.user_id = src.user_id
ON CONFLICT (h_order_pk, h_user_pk) DO NOTHING;


INSERT INTO dds.l_order_product (h_order_pk, h_product_pk)
SELECT o.h_order_pk, p.h_product_pk
FROM tmp_order src
JOIN dds.h_order o ON o.order_id = src.order_id
CROSS JOIN tmp_products tp
JOIN dds.h_product p ON p.product_id = tp.product_id
ON CONFLICT (h_order_pk, h_product_pk) DO NOTHING;


INSERT INTO dds.l_product_restaurant (h_product_pk, h_restaurant_pk)
SELECT DISTINCT p.h_product_pk, r.h_restaurant_pk
FROM tmp_products tp
JOIN dds.h_product p ON p.product_id = tp.product_id
CROSS JOIN tmp_order src
JOIN dds.h_restaurant r ON r.restaurant_id = src.restaurant_id
ON CONFLICT (h_product_pk, h_restaurant_pk) DO NOTHING;


INSERT INTO dds.l_product_category (h_product_pk, h_category_pk)
SELECT DISTINCT p.h_product_pk, c.h_category_pk
FROM tmp_products tp
JOIN dds.h_product p ON p.product_id = tp.product_id
JOIN dds.h_category c ON c.category_name = tp.category_name
ON CONFLICT (h_product_pk, h_category_pk) DO NOTHING;


-- 5. Satellites: product names

INSERT INTO dds.s_product_names (
    h_product_pk,
    name,
    load_dt,
    load_src,
    hk_product_names_hashdiff
)
SELECT
    h.h_product_pk,
    tp.product_name,
    NOW(),
    'orders-system-kafka',
    MD5(tp.product_name)::UUID
FROM tmp_products tp
JOIN dds.h_product h ON h.product_id = tp.product_id
WHERE NOT EXISTS (
    SELECT 1
    FROM dds.s_product_names s
    WHERE s.h_product_pk = h.h_product_pk
      AND s.name = tp.product_name
);


-- 6. Satellites: restaurant names

INSERT INTO dds.s_restaurant_names (
    h_restaurant_pk,
    name,
    load_dt,
    load_src,
    hk_restaurant_names_hashdiff
)
SELECT
    h.h_restaurant_pk,
    src.restaurant_name,
    NOW(),
    'orders-system-kafka',
    MD5(src.restaurant_name)::UUID
FROM tmp_order src
JOIN dds.h_restaurant h
    ON h.restaurant_id = src.restaurant_id
WHERE NOT EXISTS (
    SELECT 1
    FROM dds.s_restaurant_names s
    WHERE s.h_restaurant_pk = h.h_restaurant_pk
      AND s.name = src.restaurant_name
);


-- 7. Satellites: order cost

INSERT INTO dds.s_order_cost (
    h_order_pk,
    cost,
    payment,
    load_dt,
    load_src,
    hk_order_cost_hashdiff
)
SELECT
    h.h_order_pk,
    src.cost,
    src.payment,
    NOW(),
    'orders-system-kafka',
    MD5(src.cost::TEXT || '|' || src.payment::TEXT)::UUID
FROM tmp_order src
JOIN dds.h_order h ON h.order_id = src.order_id
WHERE NOT EXISTS (
    SELECT 1
    FROM dds.s_order_cost s
    WHERE s.h_order_pk = h.h_order_pk
      AND s.cost = src.cost
      AND s.payment = src.payment
);


-- 8. Satellites: order status

INSERT INTO dds.s_order_status (
    h_order_pk,
    status,
    load_dt,
    load_src,
    hk_order_status_hashdiff
)
SELECT
    h.h_order_pk,
    src.status,
    NOW(),
    'orders-system-kafka',
    MD5(src.status)::UUID
FROM tmp_order src
JOIN dds.h_order h ON h.order_id = src.order_id
WHERE NOT EXISTS (
    SELECT 1
    FROM dds.s_order_status s
    WHERE s.h_order_pk = h.h_order_pk
      AND s.status = src.status
);


COMMIT;
