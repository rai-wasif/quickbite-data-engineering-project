CREATE TABLE IF NOT EXISTS warehouse.fact_orders (

    fact_order_key SERIAL PRIMARY KEY,

    event_id TEXT UNIQUE,

    order_id TEXT,

    customer_key INTEGER REFERENCES warehouse.dim_customer(customer_key),

    restaurant_key INTEGER REFERENCES warehouse.dim_restaurant(restaurant_key),

    rider_key INTEGER REFERENCES warehouse.dim_rider(rider_key),

    city_key INTEGER REFERENCES warehouse.dim_city(city_key),

    date_key DATE REFERENCES warehouse.dim_date(date_key),

    order_amount NUMERIC,

    delivery_fee NUMERIC,

    delivery_minutes INTEGER,

    rating INTEGER,

    is_late BOOLEAN,

    payment_method TEXT,

    order_status TEXT,

    created_at TIMESTAMP

);