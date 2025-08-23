# Setting up Google Cloud SDK (gcloud) in VS Code Terminal

## 1. Installation Steps

### Download and Install Google Cloud SDK
```powershell
# Download the installer
$installerUrl = "https://dl.google.com/dl/cloudsdk/channels/rapid/GoogleCloudSDKInstaller.exe"
$installerPath = "$env:TEMP\GoogleCloudSDKInstaller.exe"
Invoke-WebRequest -Uri $installerUrl -OutFile $installerPath
Start-Process -Wait -FilePath $installerPath
```

### Installation Wizard Steps
1. Click "Next" on welcome screen
2. Accept terms of service
3. Choose "Single User" installation
4. Keep default installation path (typically `%LOCALAPPDATA%\Google\Cloud SDK`)
5. Accept default components
6. Allow creation of Start Menu folder
7. Complete installation

## 2. Adding to PATH
The SDK is installed in the following location:
```
%LOCALAPPDATA%\Google\Cloud SDK\google-cloud-sdk\bin
```

To add to PATH for current session:
```powershell
$env:Path += ";$env:LOCALAPPDATA\Google\Cloud SDK\google-cloud-sdk\bin"
```

## 3. Initialization and Configuration

### Initialize gcloud
```powershell
gcloud init
```

### Configuration Steps Completed
1. Chose to re-initialize default configuration
2. Completed network diagnostics check
3. Selected account: chirag.**@***gmail.com
4. Selected project: "your project"
5. Set default compute region: us-east1
6. Set default compute zone: us-east1-b

### Verify Configuration
```powershell
gcloud config list
```

## 4. Project Verification
List available projects:
```powershell
gcloud projects list
```

Output showed two projects:
- static-"****"-a0 (data-engineering-practice)
- ultra-"******"-469907-q3 (My First Project)

## 5. API Enablement
Enabled the following APIs:
```powershell
gcloud services enable storage.googleapis.com bigquery.googleapis.com dataflow.googleapis.com dataproc.googleapis.com cloudfunctions.googleapis.com cloudbuild.googleapis.com containerregistry.googleapis.com composer.googleapis.com datafusion.googleapis.com
```

### Enabled APIs List:
1. Cloud Storage API (storage.googleapis.com)
2. BigQuery API (bigquery.googleapis.com)
3. Dataflow API (dataflow.googleapis.com)
4. Dataproc API (dataproc.googleapis.com)
5. Cloud Functions API (cloudfunctions.googleapis.com)
6. Cloud Build API (cloudbuild.googleapis.com)
7. Container Registry API (containerregistry.googleapis.com)
8. Cloud Composer API (composer.googleapis.com)
9. Data Fusion API (datafusion.googleapis.com)

### Verify Enabled APIs
```powershell
gcloud services list --enabled --filter="name:(storage.googleapis.com) OR name:(bigquery.googleapis.com) OR name:(dataflow.googleapis.com) OR name:(dataproc.googleapis.com)"
```

## 6. Next Steps
After completing these steps, the Google Cloud SDK is fully configured in VS Code terminal and ready for:
- Creating and managing Cloud Storage buckets
- Working with BigQuery datasets
- Running Dataflow jobs
- Managing Dataproc clusters
- Deploying Cloud Functions
- Using other GCP services

## Troubleshooting
If `gcloud` command is not recognized:
1. Verify installation path exists: `Test-Path "$env:LOCALAPPDATA\Google\Cloud SDK"`
2. Add to PATH manually using the command in Section 2
3. Restart VS Code terminal
4. If issues persist, run `gcloud init --reinstall-components`

## 7. Setting Up Sample E-commerce Data Pipeline

### Create Cloud Storage Bucket
```powershell
# Create a new bucket in the same region as BigQuery dataset
gsutil mb -l us-east1 gs://[PROJECT-ID]-ecommerce-data
```

### Generate Sample Data
Create a Python script (`generate_sample_data.py`) to generate sample e-commerce data:
- Customers (JSON)
- Products (CSV)
- Orders (CSV)
- Order Items (CSV)

```python
# Script generates:
# - 100 customers
# - 50 products
# - 1000 orders
# - Multiple order items per order
```

### Upload Data to Cloud Storage
```powershell
# Upload all generated files to Cloud Storage
gsutil cp project/sample_data/* gs://[PROJECT-ID]-ecommerce-data/raw/
```

### Create BigQuery Dataset and Tables

1. Create Dataset:
```powershell
bq mk --location=us-east1 ecommerce_data
```

2. Create Customers Table:
```powershell
bq load --source_format=NEWLINE_DELIMITED_JSON \
    ecommerce_data.customers \
    gs://[PROJECT-ID]-ecommerce-data/raw/customers.json \
    customer_id:STRING,first_name:STRING,last_name:STRING,email:STRING,registration_date:TIMESTAMP,country:STRING
```

3. Create Products Table:
```powershell
bq load --skip_leading_rows=1 \
    --source_format=CSV \
    ecommerce_data.products \
    gs://[PROJECT-ID]-ecommerce-data/raw/products.csv \
    product_id:STRING,name:STRING,category:STRING,price:FLOAT,description:STRING,stock_quantity:INTEGER
```

4. Create Orders Table:
```powershell
bq load --skip_leading_rows=1 \
    --source_format=CSV \
    ecommerce_data.orders \
    gs://[PROJECT-ID]-ecommerce-data/raw/orders.csv \
    order_id:STRING,customer_id:STRING,order_date:TIMESTAMP,status:STRING,payment_method:STRING,total_amount:FLOAT
```

5. Create Order Items Table:
```powershell
bq load --skip_leading_rows=1 \
    --source_format=CSV \
    ecommerce_data.order_items \
    gs://[PROJECT-ID]-ecommerce-data/raw/order_items.csv \
    order_item_id:STRING,order_id:STRING,product_id:STRING,quantity:INTEGER,unit_price:FLOAT
```

### Verify Data Loading

Check tables in dataset:
```powershell
bq ls ecommerce_data
```

Verify data counts:
```powershell
bq query --nouse_legacy_sql 'SELECT COUNT(*) as customer_count, COUNT(DISTINCT country) as country_count FROM ecommerce_data.customers'
```

### Data Pipeline Structure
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

## Next Steps
After completing these steps, you can:
1. Run analytical queries across the tables
2. Set up data transformations using Dataflow
3. Create dashboards using Data Studio
4. Implement data partitioning and clustering
5. Set up scheduled data loads
6. Create data quality checks
