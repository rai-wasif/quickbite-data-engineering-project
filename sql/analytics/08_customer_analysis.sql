-- Customer Analysis
-- Shows the top 20 customers by spending.
SELECT
    customer_key,
    COUNT(*) AS orders,
    SUM(order_amount) AS spending
FROM warehouse.fact_orders
GROUP BY customer_key
ORDER BY spending DESC
LIMIT 20;
