-- Create the warehouse schema if it does not exist.
CREATE SCHEMA IF NOT EXISTS warehouse;

-- Customer dimension
-- Stores one row per customer.
CREATE TABLE IF NOT EXISTS warehouse.dim_customer (

    customer_key SERIAL PRIMARY KEY,
    customer_id TEXT UNIQUE

);

-- Restaurant dimension
-- Stores one row per restaurant and its food category.
CREATE TABLE IF NOT EXISTS warehouse.dim_restaurant (

    restaurant_key SERIAL PRIMARY KEY,
    restaurant_id TEXT UNIQUE,
    food_category TEXT

);

-- Rider dimension
-- Stores one row per delivery rider.
CREATE TABLE IF NOT EXISTS warehouse.dim_rider (

    rider_key SERIAL PRIMARY KEY,
    rider_id TEXT UNIQUE

);

-- City dimension
-- Stores one row per city.
CREATE TABLE IF NOT EXISTS warehouse.dim_city (

    city_key SERIAL PRIMARY KEY,
    city TEXT UNIQUE

);

-- Date dimension
-- Stores one row per order date for date-based reporting.
CREATE TABLE IF NOT EXISTS warehouse.dim_date (

    date_key DATE PRIMARY KEY,
    year INTEGER,
    month INTEGER,
    day INTEGER,
    weekday TEXT

);
