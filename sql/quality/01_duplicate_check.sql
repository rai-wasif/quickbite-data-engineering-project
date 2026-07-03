-- Data Quality: Duplicate Check
-- This query fails the Airflow task if duplicate event_id values exist.
DO $$
BEGIN
    IF EXISTS (
        SELECT event_id
        FROM warehouse.fact_orders
        GROUP BY event_id
        HAVING COUNT(*) > 1
    ) THEN
        RAISE EXCEPTION 'Data quality failed: duplicate event_id values found in warehouse.fact_orders';
    END IF;
END $$;
