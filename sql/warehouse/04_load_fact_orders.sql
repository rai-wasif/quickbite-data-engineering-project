INSERT INTO warehouse.fact_orders (

    event_id,
    order_id,
    customer_key,
    restaurant_key,
    rider_key,
    city_key,
    date_key,
    order_amount,
    delivery_fee,
    delivery_minutes,
    rating,
    is_late,
    payment_method,
    order_status,
    created_at

)

SELECT

    s.event_id,
    s.order_id,

    dc.customer_key,
    dr.restaurant_key,
    rd.rider_key,
    ct.city_key,

    DATE(s.order_time),

    s.order_amount,
    s.delivery_fee,
    s.delivery_minutes,
    s.rating,
    s.is_late,
    s.payment_method,
    s.order_status,
    s.created_at

FROM staging.stg_orders s

JOIN warehouse.dim_customer dc
ON s.customer_id = dc.customer_id

JOIN warehouse.dim_restaurant dr
ON s.restaurant_id = dr.restaurant_id

JOIN warehouse.dim_rider rd
ON s.rider_id = rd.rider_id

JOIN warehouse.dim_city ct
ON s.city = ct.city

ON CONFLICT (event_id) DO NOTHING;