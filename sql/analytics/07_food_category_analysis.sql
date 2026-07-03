SELECT

    r.food_category,

    COUNT(*) AS total_orders,

    SUM(f.order_amount) AS revenue

FROM warehouse.fact_orders f

JOIN warehouse.dim_restaurant r
ON f.restaurant_key = r.restaurant_key

GROUP BY r.food_category

ORDER BY revenue DESC;
