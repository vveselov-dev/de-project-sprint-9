CREATE TABLE IF NOT EXISTS cdm.user_category_counters (
    id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id UUID NOT NULL,
    category_id UUID NOT NULL,
    category_name VARCHAR(255) NOT NULL,
    order_cnt INT NOT NULL CHECK (order_cnt >= 0),
    UNIQUE (user_id, category_id)
);