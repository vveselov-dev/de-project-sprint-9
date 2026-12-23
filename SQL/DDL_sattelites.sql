CREATE TABLE IF NOT EXISTS dds.s_user_names (
    h_user_pk UUID NOT NULL REFERENCES dds.h_user(h_user_pk),
    username VARCHAR NOT NULL,
    userlogin VARCHAR NOT NULL,
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka',
    hk_user_names_hashdiff UUID NOT NULL DEFAULT gen_random_uuid(),
    PRIMARY KEY (h_user_pk, load_dt)
);


CREATE TABLE IF NOT EXISTS dds.s_product_names (
    h_product_pk UUID NOT NULL REFERENCES dds.h_product(h_product_pk),
    name VARCHAR NOT NULL,
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka',
    hk_product_names_hashdiff UUID NOT NULL DEFAULT gen_random_uuid(),
    PRIMARY KEY (h_product_pk, load_dt)
);

CREATE TABLE IF NOT EXISTS dds.s_restaurant_names (
    h_restaurant_pk UUID NOT NULL REFERENCES dds.h_restaurant(h_restaurant_pk),
    name VARCHAR NOT NULL,
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka',
    hk_restaurant_names_hashdiff UUID NOT NULL DEFAULT gen_random_uuid(),
    PRIMARY KEY (h_restaurant_pk, load_dt)
);



CREATE TABLE IF NOT EXISTS dds.s_order_cost (
    h_order_pk UUID NOT NULL REFERENCES dds.h_order(h_order_pk),
    cost DECIMAL(19, 5) NOT NULL CHECK (cost >= 0),
    payment DECIMAL(19, 5) NOT NULL CHECK (payment >= 0),
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka',
    hk_order_cost_hashdiff UUID NOT NULL DEFAULT gen_random_uuid(),
    PRIMARY KEY (h_order_pk, load_dt)
);



CREATE TABLE IF NOT EXISTS dds.s_order_status (
    h_order_pk UUID NOT NULL REFERENCES dds.h_order(h_order_pk),
    status VARCHAR NOT NULL,
    load_dt TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    load_src VARCHAR NOT NULL DEFAULT 'orders-system-kafka',
    hk_order_status_hashdiff UUID NOT NULL DEFAULT gen_random_uuid(),
    PRIMARY KEY (h_order_pk, load_dt)
);