# Setting up and Deploying the Data Pipeline in GCP

## Choice Between Python and PySpark

### Current Implementation (Python)
- Uses standard Python with pandas
- Suitable for small to medium datasets
- Runs in Cloud Functions
- Limited by memory and execution time
- Cost-effective for moderate workloads

### Recommended Change to PySpark
For big data processing, we should switch to PySpark using Dataproc:
- Better for large-scale data processing
- Distributed computing capabilities
- Built-in optimization for big data
- More cost-effective for large datasets

## Deployment Steps

### 1. Create GCP Resources

```powershell
# Set environment variables
$env:PROJECT_ID="static-bond-469907-a0"
$env:REGION="us-east1"

# Create Cloud Storage buckets
gcloud storage buckets create gs://$env:PROJECT_ID-data-input --location=$env:REGION
gcloud storage buckets create gs://$env:PROJECT_ID-data-processed --location=$env:REGION
gcloud storage buckets create gs://$env:PROJECT_ID-data-error --location=$env:REGION

# Create BigQuery dataset
bq mk --location=$env:REGION $env:PROJECT_ID:ecommerce_data

# Create tables using schema
bq mk --table $env:PROJECT_ID:ecommerce_data.customers schemas/table_schemas.json:customers
bq mk --table $env:PROJECT_ID:ecommerce_data.orders schemas/table_schemas.json:orders
bq mk --table $env:PROJECT_ID:ecommerce_data.products schemas/table_schemas.json:products
bq mk --table $env:PROJECT_ID:ecommerce_data.order_items schemas/table_schemas.json:order_items
```

### 2. Deploy Cloud Function

```powershell
# Enable required APIs
gcloud services enable cloudfunctions.googleapis.com
gcloud services enable cloudbuild.googleapis.com
gcloud services enable artifactregistry.googleapis.com

# Deploy the function
gcloud functions deploy process_data `
    --runtime python39 `
    --trigger-bucket $env:PROJECT_ID-data-input `
    --entry-point process_file `
    --memory 2048MB `
    --timeout 540s `
    --source ./functions `
    --env-vars "PROJECT_ID=$env:PROJECT_ID,DATASET_ID=ecommerce_data"
```

### 3. Test the Pipeline

```powershell
# Upload test data
gcloud storage cp ./tests/test_data/test_customers.csv gs://$env:PROJECT_ID-data-input/input/

# Check Cloud Function logs
gcloud functions logs read process_data

# Verify data in BigQuery
bq query --use_legacy_sql=false 'SELECT COUNT(*) FROM ecommerce_data.customers'
```

## Converting to PySpark Implementation

### 1. Create Dataproc Cluster

```powershell
# Enable Dataproc API
gcloud services enable dataproc.googleapis.com

# Create Dataproc cluster
gcloud dataproc clusters create spark-cluster `
    --region=$env:REGION `
    --zone=$env:REGION-b `
    --single-node `
    --master-machine-type=n1-standard-2
```

### 2. Modified Code Structure for PySpark

Create a new file `spark_processor.py`:

```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def create_spark_session():
    return SparkSession.builder \
        .appName("EcommerceDataProcessor") \
        .config("spark.jars", "gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar") \
        .getOrCreate()

def process_data(spark, input_path, project_id, dataset_id):
    # Read data
    df = spark.read.csv(input_path, header=True)
    
    # Apply transformations
    df = df.na.fill("UNKNOWN", subset=["country"])
    df = df.na.fill(0, subset=["age"])
    
    # Apply validations
    df = df.filter(col("email").contains("@"))
    
    # Write to BigQuery
    df.write \
        .format("bigquery") \
        .option("table", f"{project_id}:{dataset_id}.customers") \
        .mode("append") \
        .save()

if __name__ == "__main__":
    spark = create_spark_session()
    process_data(
        spark,
        "gs://your-bucket/input/*.csv",
        "your-project-id",
        "your-dataset"
    )
```

### 3. Submit Spark Job

```powershell
# Submit the job to Dataproc
gcloud dataproc jobs submit pyspark spark_processor.py `
    --cluster=spark-cluster `
    --region=$env:REGION `
    --jars=gs://spark-lib/bigquery/spark-bigquery-latest_2.12.jar
```

## Choosing Between Implementations

### Use Python (Current) When:
- Processing < 1GB of data per file
- Need real-time processing
- Have simple transformations
- Want minimal infrastructure
- Need lowest cost for small data

### Use PySpark When:
- Processing > 1GB of data
- Need distributed processing
- Have complex transformations
- Need scalability
- Working with true big data

## Cost Considerations

### Python (Cloud Functions)
- Free tier: 2M invocations
- Memory: $0.0000025/GB-second
- Execution: $0.0000067/GHz-second

### PySpark (Dataproc)
- Cluster cost: ~$0.10/hour for single node
- Better cost/performance for large data
- More expensive for small workloads

## Monitoring and Management

### Cloud Functions
```powershell
# View logs
gcloud functions logs read process_data

# View function details
gcloud functions describe process_data
```

### Dataproc
```powershell
# View cluster status
gcloud dataproc clusters describe spark-cluster --region=$env:REGION

# View job status
gcloud dataproc jobs list --region=$env:REGION
```

## Next Steps

1. For current Python implementation:
   - Deploy using steps in section 1-3
   - Monitor using Cloud Functions logs
   - Test with sample data

2. For PySpark migration:
   - Create Dataproc cluster
   - Modify code for PySpark
   - Test with larger datasets
   - Monitor performance
