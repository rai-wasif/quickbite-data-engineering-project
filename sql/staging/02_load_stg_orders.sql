INSERT INTO staging.stg_orders (

    event_id,
    order_id,
    customer_id,
    restaurant_id,
    rider_id,
    city,
    food_category,
    payment_method,
    order_status,
    order_amount,
    delivery_fee,
    order_time,
    accepted_time,
    pickup_time,
    delivered_time,
    rating,
    delivery_minutes,
    is_late,
    created_at

)

SELECT

    event_id,
    order_id,
    customer_id,
    restaurant_id,
    rider_id,
    city,
    food_category,
    payment_method,
    order_status,
    order_amount,
    delivery_fee,
    order_time,
    accepted_time,
    pickup_time,
    delivered_time,
    rating,

    EXTRACT(
        EPOCH FROM (
            delivered_time - order_time
        )
    ) / 60 AS delivery_minutes,

    CASE
        WHEN delivered_time - order_time > INTERVAL '45 minutes'
        THEN TRUE
        ELSE FALSE
    END AS is_late,

    created_at

FROM raw.order_events

ON CONFLICT (event_id) DO NOTHING;