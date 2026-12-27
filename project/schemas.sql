-- BigQuery Production DDL for GCP E-Commerce Data Engineering Pipeline

CREATE SCHEMA IF NOT EXISTS `ecommerce_data`;

CREATE TABLE IF NOT EXISTS `ecommerce_data.customers` (
    customer_id STRING NOT NULL,
    first_name STRING,
    last_name STRING,
    email STRING,
    registration_date TIMESTAMP,
    country STRING,
    processed_timestamp TIMESTAMP,
    source_file STRING,
    batch_id STRING
)
CLUSTER BY country;

CREATE TABLE IF NOT EXISTS `ecommerce_data.products` (
    product_id STRING NOT NULL,
    name STRING,
    category STRING,
    price FLOAT64,
    description STRING,
    stock_quantity INT64,
    processed_timestamp TIMESTAMP,
    source_file STRING,
    batch_id STRING
)
CLUSTER BY category;

CREATE TABLE IF NOT EXISTS `ecommerce_data.orders` (
    order_id STRING NOT NULL,
    customer_id STRING NOT NULL,
    order_date TIMESTAMP,
    total_amount FLOAT64,
    status STRING,
    payment_method STRING,
    processed_timestamp TIMESTAMP,
    source_file STRING,
    batch_id STRING
)
PARTITION BY DATE(order_date)
CLUSTER BY status;

CREATE TABLE IF NOT EXISTS `ecommerce_data.order_items` (
    order_item_id STRING NOT NULL,
    order_id STRING NOT NULL,
    product_id STRING NOT NULL,
    quantity INT64,
    unit_price FLOAT64,
    processed_timestamp TIMESTAMP,
    source_file STRING,
    batch_id STRING
)
CLUSTER BY order_id;
