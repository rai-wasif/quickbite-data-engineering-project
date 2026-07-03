-- Daily Sales
-- Shows total orders, sales, and average delivery time by date.
SELECT
    d.date_key,
    COUNT(*) AS total_orders,
    SUM(f.order_amount) AS total_sales,
    AVG(f.delivery_minutes) AS avg_delivery_minutes
FROM warehouse.fact_orders f
JOIN warehouse.dim_date d
    ON f.date_key = d.date_key
GROUP BY d.date_key
ORDER BY d.date_key;
