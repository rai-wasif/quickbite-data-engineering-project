-- Dashboard Summary
-- Gives one summary row for high-level dashboard KPIs.
SELECT
    COUNT(*) AS total_orders,
    SUM(order_amount) AS revenue,
    AVG(delivery_minutes) AS avg_delivery,
    AVG(rating) AS avg_rating,
    SUM(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_orders
FROM warehouse.fact_orders;
