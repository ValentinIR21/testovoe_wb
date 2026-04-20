CREATE TABLE IF NOT EXISTS orders (
    order_uid VARCHAR(255) PRIMARY KEY,
    track_number VARCHAR(255) NOT NULL,
    entry VARCHAR(100),
    delivery JSONB NOT NULL,
    payment JSONB NOT NULL,
    items JSONB NOT NULL,
    locale VARCHAR(10),
    internal_signature VARCHAR(255) DEFAULT '',
    customer_id VARCHAR(255),
    delivery_service VARCHAR(255),
    shardkey VARCHAR(50),
    sm_id INTEGER,
    date_created TIMESTAMP WITH TIME ZONE,
    oof_shard VARCHAR(50)
);

-- Индекс на ускорения запроса всех заказов клиента
CREATE INDEX IF NOT EXISTS idx_orders_costumer_id
    ON orders (customer_id);

-- Индекс для ускорения сортировки и фильтрации по дате
CREATE INDEX IF NOT EXISTS idx_orders_date_created
    ON orders (date_created DESC);

--- Индекс для поиска внутри JSONB
CREATE INDEX IF NOT EXISTS idx_orders_delivery
    ON orders USING GIN (delivery);

