CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.stg_orders (

    event_id TEXT PRIMARY KEY,

    order_id TEXT,

    customer_id TEXT,

    restaurant_id TEXT,

    rider_id TEXT,

    city TEXT,

    food_category TEXT,

    payment_method TEXT,

    order_status TEXT,

    order_amount NUMERIC,

    delivery_fee NUMERIC,

    order_time TIMESTAMP,

    accepted_time TIMESTAMP,

    pickup_time TIMESTAMP,

    delivered_time TIMESTAMP,

    rating INTEGER,

    delivery_minutes INTEGER,

    is_late BOOLEAN,

    created_at TIMESTAMP

);
