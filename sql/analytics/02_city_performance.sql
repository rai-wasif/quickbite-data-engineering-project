-- City Performance
-- Compares orders, revenue, and delivery time by city.
SELECT
    c.city,
    COUNT(*) AS total_orders,
    SUM(f.order_amount) AS revenue,
    AVG(f.delivery_minutes) AS avg_delivery_time
FROM warehouse.fact_orders f
JOIN warehouse.dim_city c
    ON f.city_key = c.city_key
GROUP BY c.city
ORDER BY revenue DESC;
