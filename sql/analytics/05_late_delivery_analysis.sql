-- Late Delivery Analysis
-- Shows how many orders were late and what percentage they represent.
SELECT
    is_late,
    COUNT(*) AS total_orders,
    ROUND(
        100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
        2
    ) AS percentage
FROM warehouse.fact_orders
GROUP BY is_late;
