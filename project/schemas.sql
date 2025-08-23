# Sample Data Schemas

## Orders Table
```sql
CREATE TABLE orders (
    order_id STRING,
    customer_id STRING,
    order_date TIMESTAMP,
    total_amount FLOAT64,
    status STRING,
    payment_method STRING
);
```

## Customers Table
```sql
CREATE TABLE customers (
    customer_id STRING,
    first_name STRING,
    last_name STRING,
    email STRING,
    registration_date TIMESTAMP,
    country STRING
);
```

## Products Table
```sql
CREATE TABLE products (
    product_id STRING,
    name STRING,
    category STRING,
    price FLOAT64,
    description STRING,
    stock_quantity INT64
);
```

## Order Items Table
```sql
CREATE TABLE order_items (
    order_item_id STRING,
    order_id STRING,
    product_id STRING,
    quantity INT64,
    unit_price FLOAT64
);
```
