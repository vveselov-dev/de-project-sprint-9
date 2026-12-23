DROP TABLE dds.l_order_product;

CREATE TABLE IF NOT EXISTS dds.l_order_product (
    hk_order_product_pk UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    h_order_pk UUID NOT NULL REFERENCES dds.h_order(h_order_pk),
    h_product_pk UUID NOT NULL REFERENCES dds.h_product(h_product_pk),
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka',
    UNIQUE (h_order_pk, h_product_pk)
);


DROP TABLE dds.l_product_restaurant;

CREATE TABLE IF NOT EXISTS dds.l_product_restaurant (
    hk_product_restaurant_pk UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    h_product_pk UUID NOT NULL REFERENCES dds.h_product(h_product_pk),
    h_restaurant_pk UUID NOT NULL REFERENCES dds.h_restaurant(h_restaurant_pk),
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka',
    UNIQUE (h_product_pk, h_restaurant_pk)
);



DROP TABLE dds.l_product_category;

CREATE TABLE IF NOT EXISTS dds.l_product_category (
    hk_product_category_pk UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    h_product_pk UUID NOT NULL REFERENCES dds.h_product(h_product_pk),
    h_category_pk UUID NOT NULL REFERENCES dds.h_category(h_category_pk),
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka',
    UNIQUE (h_product_pk, h_category_pk)
);



CREATE TABLE IF NOT EXISTS dds.l_order_user (
    hk_order_user_pk UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    h_order_pk UUID NOT NULL REFERENCES dds.h_order(h_order_pk),
    h_user_pk UUID NOT NULL REFERENCES dds.h_user(h_user_pk),
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka',
    UNIQUE (h_order_pk, h_user_pk)
);