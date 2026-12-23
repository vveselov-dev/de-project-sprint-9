drop table stg.order_events;
CREATE TABLE IF NOT EXISTS stg.order_events (
    id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    object_id INT NOT NULL UNIQUE,
    payload JSON NOT NULL,
    object_type VARCHAR NOT NULL,
    sent_dttm TIMESTAMP NOT NULL
);