-- Restaurant Performance
-- Shows the top 20 restaurants by revenue.
SELECT
    r.restaurant_id,
    COUNT(*) AS total_orders,
    SUM(f.order_amount) AS revenue,
    AVG(f.rating) AS avg_rating
FROM warehouse.fact_orders f
JOIN warehouse.dim_restaurant r
    ON f.restaurant_key = r.restaurant_key
GROUP BY r.restaurant_id
ORDER BY revenue DESC
LIMIT 20;
