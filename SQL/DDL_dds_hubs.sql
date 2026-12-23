CREATE SCHEMA IF NOT EXISTS dds;

-- Хаб пользователей
CREATE TABLE IF NOT EXISTS dds.h_user (
    h_user_pk UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id VARCHAR NOT NULL UNIQUE,
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka'
);

-- Хаб продуктов
CREATE TABLE IF NOT EXISTS dds.h_product (
    h_product_pk UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id VARCHAR NOT NULL UNIQUE,
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka'
);

-- Хаб категорий
DROP TABLE dds.h_category;
CREATE TABLE IF NOT EXISTS dds.h_category (
    h_category_pk UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    category_name VARCHAR NOT NULL UNIQUE,
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka'
);

-- Хаб ресторанов
CREATE TABLE IF NOT EXISTS dds.h_restaurant (
    h_restaurant_pk UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    restaurant_id VARCHAR NOT NULL UNIQUE,
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka'
);

-- Хаб заказов
DROP TABLE dds.h_order;
CREATE TABLE IF NOT EXISTS dds.h_order (
    h_order_pk UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id int NOT NULL UNIQUE,
    order_dt TIMESTAMP NOT NULL,
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka'
);