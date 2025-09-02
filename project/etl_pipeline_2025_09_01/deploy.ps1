# Set your Write-Host "Deploying Orchestrator Function..."
gcloud functions deploy etl-orchestrator `
    --runtime python39 `
    --trigger-bucket raw-data-bucket-2025 `
    --source ./functions/orchestrator `
    --entry-point pipeline_orchestrator `
    --region $REGION `
    --memory 512MB `
    --timeout 540s `
    --no-gen2-entry-point health_check \ject ID
$PROJECT_ID="static-bond-469907-a0"
$REGION="us-central1"

# Enable required APIs
gcloud services enable cloudfunctions.googleapis.com
gcloud services enable cloudbuild.googleapis.com
gcloud services enable dataproc.googleapis.com
gcloud services enable bigquery.googleapis.com

# Deploy Orchestrator Function
Write-Host "Deploying Orchestrator Function..."
gcloud functions deploy etl-orchestrator `
    --gen2 `
    --runtime python39 `
    --trigger-http `
    --source ./functions/orchestrator `
    --entry-point pipeline_orchestrator `
    --region $REGION `
    --memory 512MB `
    --timeout 540s `
    --allow-unauthenticated

# Deploy Validation Function
Write-Host "Deploying Validation Function..."
gcloud functions deploy validate-data `
    --runtime python39 `
    --trigger-http `
    --source ./functions/validation `
    --entry-point validate_data `
    --region $REGION

# Deploy Dataproc Management Function
Write-Host "Deploying Dataproc Management Function..."
gcloud functions deploy manage-dataproc `
    --runtime python39 `
    --trigger-http `
    --source ./functions/dataproc `
    --entry-point manage_dataproc `
    --region $REGION

# Deploy Spark Job Function
Write-Host "Deploying Spark Job Function..."
gcloud functions deploy submit-spark-job `
    --runtime python39 `
    --trigger-http `
    --source ./functions/spark `
    --entry-point submit_spark_job `
    --region $REGION

# Deploy BigQuery Loading Function
Write-Host "Deploying BigQuery Loading Function..."
gcloud functions deploy load-bigquery `
    --runtime python39 `
    --trigger-http `
    --source ./functions/bigquery `
    --entry-point load_bigquery `
    --region $REGION

Write-Host "Setting up IAM roles..."
# Add necessary IAM roles to the Cloud Functions service account
$SERVICE_ACCOUNT="$PROJECT_ID@appspot.gserviceaccount.com"
gcloud projects add-iam-policy-binding $PROJECT_ID `
    --member="serviceAccount:$SERVICE_ACCOUNT" `
    --role="roles/dataproc.admin"
gcloud projects add-iam-policy-binding $PROJECT_ID `
    --member="serviceAccount:$SERVICE_ACCOUNT" `
    --role="roles/bigquery.dataEditor"
gcloud projects add-iam-policy-binding $PROJECT_ID `
    --member="serviceAccount:$SERVICE_ACCOUNT" `
    --role="roles/storage.admin"

Write-Host "Creating BigQuery dataset..."
# Create BigQuery dataset
bq mk --dataset "$PROJECT_ID.etl_pipeline_data" --description "ETL Pipeline Dataset" --location "US"

Write-Host "Deployment completed!"
