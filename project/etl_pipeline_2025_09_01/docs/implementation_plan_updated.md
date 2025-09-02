# Updated Implementation Plan

## Phase 1: Infrastructure Setup

### 1. Cloud Storage Setup (Unchanged)
```bash
# Create buckets for different layers
gsutil mb -l us-central1 gs://raw-data-bucket-2025
gsutil mb -l us-central1 gs://processed-data-bucket-2025
gsutil mb -l us-central1 gs://archive-data-bucket-2025
```

### 2. Cloud Functions Setup
```bash
# Deploy orchestrator function
gcloud functions deploy pipeline-orchestrator \
    --runtime python39 \
    --trigger-http \
    --memory 256MB \
    --timeout 540s

# Deploy data validation function
gcloud functions deploy validate-data \
    --runtime python39 \
    --trigger-http \
    --memory 256MB

# Deploy Dataproc management function
gcloud functions deploy manage-dataproc \
    --runtime python39 \
    --trigger-http \
    --memory 256MB \
    --timeout 540s
```

### 3. Cloud Scheduler Setup
```bash
# Create scheduler job for pipeline
gcloud scheduler jobs create http pipeline-trigger \
    --schedule="0 2 * * *" \
    --uri="[ORCHESTRATOR_FUNCTION_URL]" \
    --http-method=POST
```

### 4. BigQuery Setup (Unchanged)
```sql
-- Create datasets
CREATE SCHEMA IF NOT EXISTS `project_id.raw_data`;
CREATE SCHEMA IF NOT EXISTS `project_id.processed_data`;
CREATE SCHEMA IF NOT EXISTS `project_id.reporting_data`;
```

## Phase 2: Development

### 1. Cloud Functions Development
- Create Python functions for:
  ```
  /functions/
  ├── orchestrator/
  │   └── main.py       # Main orchestration logic
  ├── validation/
  │   └── main.py       # Data validation
  ├── dataproc/
  │   └── main.py       # Cluster & job management
  └── bigquery/
      └── main.py       # Data loading
  ```

### 2. PySpark Scripts (Unchanged)
- Location: `/spark/transformations/`
- Files:
  - customer_transform.py
  - order_transform.py
  - product_transform.py

### 3. Monitoring Setup
```bash
# Create custom metrics
gcloud monitoring metrics create \
    custom.googleapis.com/etl/function_executions

# Set up alerts
gcloud monitoring channels create \
    --display-name="ETL Alerts Email"
```

## Phase 3: Testing

### 1. Local Testing
```bash
# Install Functions Framework
pip install functions-framework

# Test functions locally
functions-framework --target=orchestrator
```

### 2. Integration Testing
- Test end-to-end flow
- Verify error handling
- Check monitoring

## Phase 4: Deployment

### 1. Deploy Functions
```bash
# Deploy all functions
for func in orchestrator validation dataproc bigquery; do
    gcloud functions deploy $func \
        --source=./functions/$func \
        --runtime=python39
done
```

### 2. Verify Deployment
- Test function URLs
- Check scheduler jobs
- Verify monitoring

## Cost Management

### Free Tier Usage Tracking
- Cloud Functions: Track invocations (2M free/month)
- Cloud Storage: Monitor storage (5GB free)
- BigQuery: Track query usage (1TB free/month)
- Dataproc: Monitor cluster hours

### Cost Optimization
1. Delete Dataproc clusters after jobs
2. Use minimum function memory
3. Optimize BigQuery queries
4. Archive old data

## Maintenance Procedures

### Regular Tasks
- Monitor function execution logs
- Check error rates
- Verify data quality
- Update dependencies

### Backup Procedures
- Backup configurations
- Export critical data
- Document changes
