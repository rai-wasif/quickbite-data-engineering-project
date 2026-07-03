"""
QuickBite Airflow pipeline.

This DAG does not store SQL inside Python.
It runs the SQL files from the project sql/ folder in the correct order.

Pipeline flow:

raw.order_events
    -> staging.stg_orders
    -> warehouse dimension tables
    -> warehouse.fact_orders
    -> data quality checks
    -> analytics query checks
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


# DAG_ID is the name shown in the Airflow UI.
DAG_ID = "quickbite_pipeline"

# This connection is created from docker-compose.yml:
# AIRFLOW_CONN_QUICKBITE_POSTGRES=postgresql://...
POSTGRES_CONN_ID = "quickbite_postgres"

# This is where Docker mounts the local sql/ folder inside Airflow.
# Example:
#   Local file:    sql/staging/02_load_stg_orders.sql
#   Airflow file: /opt/airflow/sql/staging/02_load_stg_orders.sql
SQL_TEMPLATE_SEARCH_PATH = "/opt/airflow/sql"


# These settings apply to every task in this DAG.
default_args = {
    # Owner name shown in the Airflow UI.
    "owner": "quickbite",

    # Each DAG run should be independent.
    "depends_on_past": False,

    # We are not using email alerts in this local project.
    "email_on_failure": False,

    # Retry failed tasks in case PostgreSQL is briefly unavailable.
    "retries": 2,
    "retry_delay": timedelta(minutes=1),

    # Airflow needs a start date, even when schedule=None.
    "start_date": datetime(2026, 7, 3),
}


# The DAG is the workflow container.
# schedule=None means it runs only when you manually trigger it.
# catchup=False means Airflow will not run old missed dates.
with DAG(
    dag_id=DAG_ID,
    description="Run QuickBite SQL transformations from staging to analytics.",
    default_args=default_args,
    schedule=None,
    catchup=False,
    template_searchpath=[SQL_TEMPLATE_SEARCH_PATH],
    tags=["quickbite", "postgres", "warehouse"],
) as dag:
    # Start marker. This makes the graph easier to read.
    start = EmptyOperator(task_id="start")

    # Task 1: Load raw Kafka events into the staging table.
    # SQL file:
    #   sql/staging/02_load_stg_orders.sql
    load_staging = SQLExecuteQueryOperator(
        task_id="load_staging",
        conn_id=POSTGRES_CONN_ID,
        sql="staging/02_load_stg_orders.sql",
    )

    # Task 2: Load dimension tables from staging.
    # This must run before the fact table because fact_orders needs dimension keys.
    # SQL file:
    #   sql/warehouse/02_load_dimensions.sql
    load_dimensions = SQLExecuteQueryOperator(
        task_id="load_dimensions",
        conn_id=POSTGRES_CONN_ID,
        sql="warehouse/02_load_dimensions.sql",
    )

    # Task 3: Load the main fact table.
    # This joins staging rows with dimension tables.
    # SQL file:
    #   sql/warehouse/04_load_fact_orders.sql
    load_fact_table = SQLExecuteQueryOperator(
        task_id="load_fact_table",
        conn_id=POSTGRES_CONN_ID,
        sql="warehouse/04_load_fact_orders.sql",
    )

    # Task 4: Run data quality checks.
    # If this SQL raises an error, Airflow marks the task as failed.
    # SQL file:
    #   sql/quality/01_duplicate_check.sql
    data_quality = SQLExecuteQueryOperator(
        task_id="data_quality",
        conn_id=POSTGRES_CONN_ID,
        sql="quality/01_duplicate_check.sql",
    )

    # Task 5: Run analytics SQL files.
    # These SELECT queries confirm the warehouse can answer dashboard questions.
    # Later, you can replace these with CREATE VIEW or REFRESH MATERIALIZED VIEW.
    refresh_analytics = SQLExecuteQueryOperator(
        task_id="refresh_analytics",
        conn_id=POSTGRES_CONN_ID,
        sql=[
            "analytics/01_daily_sales.sql",
            "analytics/02_city_performance.sql",
            "analytics/03_restaurant_performance.sql",
            "analytics/04_rider_performance.sql",
            "analytics/05_late_delivery_analysis.sql",
            "analytics/06_payment_method_analysis.sql",
            "analytics/07_food_category_analysis.sql",
            "analytics/08_customer_analysis.sql",
            "analytics/09_dashboard_summary.sql",
        ],
    )

    # Finish marker. This shows the pipeline completed.
    finish = EmptyOperator(task_id="finish")

    # Task order:
    # 1. Start
    # 2. Load staging
    # 3. Load dimensions
    # 4. Load fact table
    # 5. Run quality checks
    # 6. Run analytics checks
    # 7. Finish
    start >> load_staging >> load_dimensions >> load_fact_table
    load_fact_table >> data_quality >> refresh_analytics >> finish
