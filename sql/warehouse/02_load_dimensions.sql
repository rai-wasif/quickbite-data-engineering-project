-- Load customer dimension
-- Adds each unique customer from staging.stg_orders.
INSERT INTO warehouse.dim_customer (
    customer_id
)
SELECT DISTINCT
    customer_id
FROM staging.stg_orders
ON CONFLICT (customer_id) DO NOTHING;

-- Load restaurant dimension
-- Adds each unique restaurant and its food category.
INSERT INTO warehouse.dim_restaurant (
    restaurant_id,
    food_category
)
SELECT DISTINCT
    restaurant_id,
    food_category
FROM staging.stg_orders
ON CONFLICT (restaurant_id) DO NOTHING;

-- Load rider dimension
-- Adds each unique rider from staging.stg_orders.
INSERT INTO warehouse.dim_rider (
    rider_id
)
SELECT DISTINCT
    rider_id
FROM staging.stg_orders
ON CONFLICT (rider_id) DO NOTHING;

-- Load city dimension
-- Adds each unique city from staging.stg_orders.
INSERT INTO warehouse.dim_city (
    city
)
SELECT DISTINCT
    city
FROM staging.stg_orders
ON CONFLICT (city) DO NOTHING;

-- Load date dimension
-- Adds each unique order date and useful date parts.
INSERT INTO warehouse.dim_date (
    date_key,
    year,
    month,
    day,
    weekday
)
SELECT DISTINCT
    DATE(order_time) AS date_key,
    EXTRACT(YEAR FROM order_time) AS year,
    EXTRACT(MONTH FROM order_time) AS month,
    EXTRACT(DAY FROM order_time) AS day,
    TRIM(TO_CHAR(order_time, 'Day')) AS weekday
FROM staging.stg_orders
ON CONFLICT (date_key) DO NOTHING;
