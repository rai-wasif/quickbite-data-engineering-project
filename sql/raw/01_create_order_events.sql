CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.order_events (

    event_id TEXT PRIMARY KEY,

    order_id TEXT,

    customer_id TEXT,

    restaurant_id TEXT,

    rider_id TEXT,

    city TEXT,

    food_category TEXT,

    order_status TEXT,

    order_amount NUMERIC,

    delivery_fee NUMERIC,

    payment_method TEXT,

    order_time TIMESTAMP,

    accepted_time TIMESTAMP,

    pickup_time TIMESTAMP,

    delivered_time TIMESTAMP,

    rating INTEGER,

    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP

);
