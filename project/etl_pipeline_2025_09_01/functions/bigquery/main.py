import functions_framework
from google.cloud import bigquery
from google.cloud import storage
import logging
import json

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def load_to_bigquery(project_id, dataset_id, table_id, source_uri):
    """Load data from GCS to BigQuery"""
    try:
        # Create BigQuery client
        client = bigquery.Client()
        
        # Configure the load job
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE
        )
        
        # Start the load job
        load_job = client.load_table_from_uri(
            source_uri,
            f"{project_id}.{dataset_id}.{table_id}",
            job_config=job_config
        )
        
        # Wait for job to complete
        load_job.result()
        
        # Get the table and check the number of rows
        table = client.get_table(f"{project_id}.{dataset_id}.{table_id}")
        logger.info(f"Loaded {table.num_rows} rows into {table_id}")
        
        return True
        
    except Exception as e:
        logger.error(f"Error loading to BigQuery: {str(e)}")
        return False

@functions_framework.http
def load_bigquery(request):
    """Cloud Function to load data into BigQuery"""
    try:
        request_json = request.get_json(silent=True)
        
        project_id = "static-bond-469907-a0"
        bucket_name = request_json['bucket']
        dataset_id = request_json['dataset']
        tables = request_json['tables']
        
        success = True
        for source_table, target_table in tables.items():
            source_uri = f"gs://{bucket_name}/processed/{source_table}/*.parquet"
            
            if not load_to_bigquery(project_id, dataset_id, target_table, source_uri):
                success = False
                break
        
        if success:
            return json.dumps({
                'status': 'success',
                'message': 'Data loaded to BigQuery successfully'
            })
        else:
            return json.dumps({
                'status': 'error',
                'message': 'Failed to load data to BigQuery'
            })
            
    except Exception as e:
        logger.error(f"BigQuery load function error: {str(e)}")
        return json.dumps({
            'status': 'error',
            'message': str(e)
        })
