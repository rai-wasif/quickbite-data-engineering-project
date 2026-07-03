-- Payment Method Analysis
-- Shows orders and revenue by payment method.
SELECT
    payment_method,
    COUNT(*) AS total_orders,
    SUM(order_amount) AS revenue
FROM warehouse.fact_orders
GROUP BY payment_method
ORDER BY revenue DESC;
