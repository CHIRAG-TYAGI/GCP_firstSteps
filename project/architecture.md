# E-commerce Data Pipeline Project

## Project Overview
Build an end-to-end data pipeline that processes e-commerce data using GCP services within the free tier limits.

## Architecture Design

### 1. Data Sources
- Sample e-commerce orders (CSV files)
- Customer information (JSON files)
- Product catalog (CSV files)
- Mock real-time order stream

### 2. Data Flow Architecture
```
[Data Sources] 
    → [Cloud Storage (Data Lake)]
        → [Dataflow/Apache Beam (ETL)]
            → [BigQuery (Data Warehouse)]
                → [BigQuery ML (Analytics)]
                    → [Data Studio (Visualization)]
```

### 3. Components Description

#### Storage Layer
- **Cloud Storage**
  - Raw data storage
  - Processed data storage
  - Temporary storage for processing

#### Processing Layer
- **Cloud Dataflow**
  - Batch processing of historical data
  - Stream processing of real-time orders
  - Data transformation and cleaning

#### Data Warehouse
- **BigQuery**
  - Structured data storage
  - Data partitioning
  - Query optimization

#### Analytics
- **BigQuery ML**
  - Customer segmentation
  - Product recommendations
  - Sales forecasting

#### Visualization
- **Data Studio**
  - Sales dashboards
  - Customer insights
  - Product performance

## Implementation Phases

### Phase 1: Data Storage & Ingestion
- Set up Cloud Storage buckets
- Create data schemas
- Implement data loading scripts

### Phase 2: Data Processing
- Develop Dataflow pipelines
- Implement data transformations
- Set up data quality checks

### Phase 3: Analytics & Visualization
- Create BigQuery views
- Implement ML models
- Build dashboards

## Sample Datasets
- orders.csv
- customers.json
- products.csv
- daily_transactions.csv
