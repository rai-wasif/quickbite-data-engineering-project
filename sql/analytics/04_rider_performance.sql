-- Rider Performance
-- Shows deliveries, average delivery time, and average rating by rider.
SELECT
    r.rider_id,
    COUNT(*) AS deliveries,
    AVG(f.delivery_minutes) AS avg_delivery_time,
    AVG(f.rating) AS avg_rating
FROM warehouse.fact_orders f
JOIN warehouse.dim_rider r
    ON f.rider_key = r.rider_key
GROUP BY r.rider_id
ORDER BY deliveries DESC;
