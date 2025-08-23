# Deploy structured data processing pipeline

# 1. Create Cloud Storage buckets
gsutil mb -l us-east1 gs://$env:PROJECT_ID-data-pipeline
gsutil mb -l us-east1 gs://$env:PROJECT_ID-data-pipeline-archive

# Create folder structure in the main bucket
$folders = @("input", "processed", "error", "error_logs")
foreach ($folder in $folders) {
    $null = New-Item -ItemType File -Path "temp.keep" -Force
    gsutil cp temp.keep gs://$env:PROJECT_ID-data-pipeline/$folder/.keep
    Remove-Item -Path "temp.keep" -Force
}

# 2. Create BigQuery dataset and tables
bq mk --location=us-east1 structured_data

# Create tables using schema definitions
$tables = @("customers", "orders", "products", "order_items")
foreach ($table in $tables) {
    bq mk --table structured_data.staging_$table schemas/table_schemas.json:$table
    bq mk --table structured_data.prod_$table schemas/table_schemas.json:$table
}

# 3. Deploy Cloud Function
gcloud functions deploy process_structured_data `
    --runtime python39 `
    --trigger-resource "$env:PROJECT_ID-data-pipeline" `
    --trigger-event google.storage.object.finalize `
    --entry-point process_file `
    --memory 2048MB `
    --timeout 540s `
    --set-env-vars "PROJECT_ID=$env:PROJECT_ID,DATASET_ID=structured_data"
