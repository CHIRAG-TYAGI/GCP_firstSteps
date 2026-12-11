# GCP E-Commerce Data Engineering Pipeline

An end-to-end Google Cloud Platform data engineering pipeline processing synthetic e-commerce customer, product, and order streams from raw object storage into analytical BigQuery warehouse schemas.

## Architecture Flow
```text
Synthetic E-Commerce Generator (JSON / CSV)
        |
        v
Google Cloud Storage (Raw Landing Zone)
   |-- customers.json
   |-- products.csv
   |-- orders.csv
   |-- order_items.csv
        |
        v  (Cloud Functions / Dataflow ETL)
BigQuery Data Warehouse (`ecommerce_data.*`)
        |
        v
BI & Analytical Reporting
```

## Project Structure

```
├── docs/
│   ├── learning_plan.md           # 7-day learning plan
│   ├── daily_activities/         
│   │   └── day1_guide.md         # Detailed Day 1 activities
│   └── setup_guides/
│       └── setting_up_gcloud_in_vscode.md  # GCP SDK setup guide
│
├── project/
│   ├── architecture.md           # Project architecture documentation
│   ├── generate_sample_data.py  # Sample data generation script
│   ├── schemas.sql             # Database schemas
│   └── sample_data/           # Generated sample data
│       ├── customers.json
│       ├── products.csv
│       ├── orders.csv
│       └── order_items.csv
```

## Getting Started

1. Follow the setup guide in `docs/setup_guides/setting_up_gcloud_in_vscode.md`
2. Review the learning plan in `docs/learning_plan.md`
3. Start with Day 1 activities in `docs/daily_activities/day1_guide.md`

## Project Components

### 1. Sample Data Generator
- Generates realistic e-commerce data
- Creates customers, products, orders, and order items
- Outputs both JSON and CSV formats

### 2. GCP Services Used
- Cloud Storage (data lake)
- BigQuery (data warehouse)
- Cloud Functions (serverless compute)
- Dataflow (data processing)
- Data Studio (visualization)

### 3. Data Pipeline
```
Raw Data (Cloud Storage)
    ├── customers.json
    ├── products.csv
    ├── orders.csv
    └── order_items.csv
    
BigQuery Tables
    ├── ecommerce_data.customers
    ├── ecommerce_data.products
    ├── ecommerce_data.orders
    └── ecommerce_data.order_items
```

## Learning Path

1. **Day 1**: Foundation & Storage
   - GCP Environment Setup
   - Cloud Storage Basics
   - BigQuery Fundamentals

2. **Days 2-7**: Advanced Topics
   - Data Processing with Dataflow
   - Apache Beam Programming
   - Data Warehouse Design
   - Pipeline Orchestration
   - Analytics and ML

## Prerequisites
- Python 3.x
- Google Cloud SDK
- VS Code
- GCP Account (Free Tier)
