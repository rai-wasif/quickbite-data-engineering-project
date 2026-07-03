# QuickBite Real-Time Data Engineering Platform

QuickBite is an end-to-end, production-style data engineering project that simulates a food delivery platform and processes order events from streaming ingestion to analytics dashboards.

The project is designed as a resume-ready data engineering case study: it includes synthetic event generation, Kafka streaming, PostgreSQL raw/staging/warehouse layers, Airflow orchestration, SQL analytics, Dockerized infrastructure, and Metabase dashboards.

## Tech Stack

![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![Metabase](https://img.shields.io/badge/Metabase-509EE3?style=for-the-badge&logo=metabase&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-336791?style=for-the-badge&logo=postgresql&logoColor=white)
![Pandas](https://img.shields.io/badge/Pandas-150458?style=for-the-badge&logo=pandas&logoColor=white)
![Faker](https://img.shields.io/badge/Faker-3776AB?style=for-the-badge&logo=python&logoColor=white)
![pgAdmin](https://img.shields.io/badge/pgAdmin-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)

| Layer | Tools | Purpose |
| --- | --- | --- |
| Data generation | Python, Faker | Create realistic food delivery order events |
| Streaming | Apache Kafka, Zookeeper | Publish and consume real-time order events |
| Storage | PostgreSQL | Store raw, staging, warehouse, and analytics-ready data |
| Transformation | SQL | Clean, enrich, model, and aggregate events |
| Orchestration | Apache Airflow | Run ETL tasks with dependencies and retries |
| Visualization | Metabase | Build BI dashboards and business KPIs |
| Infrastructure | Docker Compose | Run the full local platform reproducibly |

## Project Demo

Watch the complete project demonstration:

https://drive.google.com/file/d/11n6Sl-f801h2h2GSrsDDHIXDIJmaGGv5/view?usp=sharing

## Project Overview

QuickBite simulates a food delivery business similar to Foodpanda, Uber Eats, DoorDash, or Swiggy. Instead of relying on static sample datasets, the project generates realistic order events and streams them through a modern data pipeline.

The pipeline answers practical business questions such as:

- How many orders were placed each day?
- Which cities and restaurants generated the most revenue?
- What is the average delivery time?
- How many orders were delivered late?
- Which payment methods and food categories are most popular?
- How are customer ratings distributed?

## Architecture

```mermaid
flowchart LR
    A[Python synthetic order generator] --> B[Kafka producer]
    B --> C[(Kafka topic: order_events)]
    C --> D[Kafka consumer]
    D --> E[(PostgreSQL raw.order_events)]
    E --> F[Airflow SQL pipeline]
    F --> G[staging.stg_orders]
    G --> H[Warehouse dimensions]
    G --> I[warehouse.fact_orders]
    I --> J[Analytics SQL]
    J --> K[Metabase dashboards]
```

Data first lands in the raw layer through the Kafka consumer. Airflow then orchestrates SQL transformations from raw data into staging, warehouse dimensions, the fact table, quality checks, and analytics queries.

## Key Features

- Generates 100,000+ realistic food delivery events with customers, restaurants, riders, cities, payment methods, order statuses, timestamps, delivery fees, and ratings.
- Streams order events into Kafka using a Python producer.
- Consumes Kafka messages and writes them into PostgreSQL with duplicate-safe inserts.
- Converts partial delivery milestone times into full PostgreSQL timestamps.
- Builds a staging layer with derived fields such as delivery minutes and late-delivery flags.
- Implements a star schema warehouse with customer, restaurant, rider, city, date, and order fact tables.
- Runs Airflow tasks in dependency order with retries and data quality validation.
- Provides analytics SQL for daily sales, city performance, restaurant performance, rider performance, payment distribution, late deliveries, food categories, customer analysis, and dashboard KPIs.
- Visualizes business metrics in Metabase dashboards.

## Data Model

### Raw Layer

`raw.order_events` stores every event consumed from Kafka. This layer preserves the source event fields for auditability and replay-style analysis.

### Staging Layer

`staging.stg_orders` cleans and enriches the raw events.

Important derived fields:

- `delivery_minutes`
- `is_late`
- normalized timestamp columns
- cleaned rating values

### Warehouse Layer

The warehouse follows a star schema for fast analytical reporting.

Dimension tables:

- `warehouse.dim_customer`
- `warehouse.dim_restaurant`
- `warehouse.dim_rider`
- `warehouse.dim_city`
- `warehouse.dim_date`

Fact table:

- `warehouse.fact_orders`

### Analytics Layer

The analytics SQL files support dashboard-ready questions including revenue trends, top cities, restaurant performance, rider performance, late deliveries, payment method distribution, and executive summary KPIs.

## Screenshots

<table>
  <tr>
    <td width="50%">
      <strong>Airflow DAG Graph</strong><br>
      <img src="docs/screenshots/airflow-dag-graph.png" alt="Airflow DAG graph showing the QuickBite ETL workflow">
    </td>
    <td width="50%">
      <strong>PostgreSQL Raw Events Table</strong><br>
      <img src="docs/screenshots/postgres-order-events-table.png" alt="PostgreSQL raw order events table in pgAdmin">
    </td>
  </tr>
  <tr>
    <td width="50%">
      <strong>Metabase Orders Dashboard</strong><br>
      <img src="docs/screenshots/metabase-orders-dashboard.png" alt="Metabase orders dashboard with order growth and city metrics">
    </td>
    <td width="50%">
      <strong>Metabase Revenue Dashboard</strong><br>
      <img src="docs/screenshots/metabase-revenue-dashboard.png" alt="Metabase revenue dashboard with revenue trend and category charts">
    </td>
  </tr>
  <tr>
    <td width="50%">
      <strong>Executive KPI Dashboard</strong><br>
      <img src="docs/screenshots/quickbite-executive-dashboard.png" alt="QuickBite executive KPI dashboard">
    </td>
    <td width="50%">
      <strong>Kafka Producer Terminal Output</strong><br>
      <img src="docs/screenshots/producer-terminal-output.png" alt="Kafka producer terminal output sending QuickBite order events">
    </td>
  </tr>
</table>

## Repository Structure

```text
quickbite-data-engineering-project/
|-- airflow/
|   |-- dags/
|   |   `-- quickbite_pipeline.py
|   |-- logs/
|   `-- plugins/
|-- data/
|   `-- sample_events/
|-- docs/
|   `-- screenshots/
|-- sql/
|   |-- raw/
|   |-- staging/
|   |-- warehouse/
|   |-- quality/
|   `-- analytics/
|-- src/
|   |-- consumer/
|   |-- database/
|   |-- data_generation/
|   `-- producer/
|-- docker-compose.yml
|-- requirements.txt
`-- README.md
```

## How to Run Locally

### 1. Clone the Repository

```bash
git clone https://github.com/rai-wasif/quickbite-data-engineering-project.git
cd quickbite-data-engineering-project
```

### 2. Create the Environment File

```powershell
Copy-Item .env.example .env
```

Default local credentials are included for development.

### 3. Install Python Dependencies

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 4. Start Docker Services

```bash
docker compose up -d
```

Services started by Docker Compose:

- PostgreSQL
- pgAdmin
- Zookeeper
- Kafka
- Airflow webserver
- Airflow scheduler
- Metabase

### 5. Initialize Database Tables

Run the DDL files once before starting the consumer.

```powershell
@(
  ".\sql\raw\01_create_order_events.sql",
  ".\sql\staging\01_create_stg_orders.sql",
  ".\sql\warehouse\01_create_dimensions.sql",
  ".\sql\warehouse\03_create_fact_orders.sql"
) | ForEach-Object {
  Get-Content $_ | docker compose exec -T postgres psql -U quickbite_user -d quickbite_db
}
```

### 6. Generate Optional Sample Files

```bash
python src/data_generation/generate_orders.py --rows 100000
```

This writes local CSV and JSONL files to `data/sample_events/`.

### 7. Stream Events into Kafka

Open one terminal for the consumer:

```bash
python src/consumer/order_event_consumer.py
```

Open another terminal for the producer:

```bash
python src/producer/order_event_producer.py --max-events 100000
```

The consumer writes Kafka events into `raw.order_events`.

### 8. Run the Airflow Pipeline

Open Airflow:

```text
http://localhost:8080
```

Default login:

```text
username: airflow
password: airflow
```

Trigger the `quickbite_pipeline` DAG. The DAG loads staging data, dimensions, the fact table, data quality checks, and analytics queries.

### 9. Explore the Data

pgAdmin:

```text
http://localhost:5050
```

Metabase:

```text
http://localhost:3000
```

When connecting Metabase or pgAdmin from inside Docker, use `postgres` as the database host.

```text
host: postgres
port: 5432
database: quickbite_db
username: quickbite_user
password: quickbite_password
```

## Airflow Pipeline

The Airflow DAG runs the SQL pipeline in this order:

```text
start
-> load_staging
-> load_dimensions
-> load_fact_table
-> data_quality
-> refresh_analytics
-> finish
```

The data quality task checks for duplicate `event_id` values in `warehouse.fact_orders` and fails the DAG if duplicates are found.

## Example Analytics

The project includes SQL analysis for:

- daily sales and revenue trends
- city-level order and revenue performance
- top restaurants by revenue, order count, and rating
- rider delivery performance
- late delivery analysis
- payment method distribution
- food category performance
- customer order behavior
- dashboard summary KPIs

## Resume Highlights

This project demonstrates hands-on experience with:

- real-time event streaming with Kafka
- Python producer and consumer development
- PostgreSQL schema design and SQL transformations
- layered data architecture: raw, staging, warehouse, analytics
- star schema dimensional modeling
- Airflow DAG orchestration
- Dockerized local infrastructure
- data quality checks
- BI dashboard development with Metabase
- end-to-end data engineering project documentation

## Future Improvements

- Add dbt for modular SQL transformations and lineage.
- Add Great Expectations for richer data quality validation.
- Add Spark Structured Streaming for large-scale stream processing.
- Add CI checks for Python linting, SQL validation, and test execution.
- Deploy the warehouse and orchestration layer on a cloud platform.
- Add monitoring with Prometheus and Grafana.

## Author

**Muhammad Wasif**

GitHub: https://github.com/rai-wasif

## License

This project is licensed under the MIT License and is intended for educational and portfolio use.
