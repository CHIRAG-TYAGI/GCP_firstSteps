import functions_framework
from google.cloud import dataproc_v1
from google.cloud import storage
import logging
import json

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def submit_spark_job(project_id, region, cluster_name, spark_file, input_file, input_bucket, output_bucket):
    """Submit a Spark job to Dataproc"""
    try:
        # Create the job client
        job_client = dataproc_v1.JobControllerClient()
        
        # Configure the job
        job = {
            "placement": {
                "cluster_name": cluster_name
            },
            "pyspark_job": {
                "main_python_file_uri": spark_file,
                "args": [
                    f"gs://{input_bucket}/{input_file}",
                    f"gs://{output_bucket}/processed/"
                ]
            }
        }
        
        # Submit the job
        operation = job_client.submit_job_as_operation(
            request={
                "project_id": project_id,
                "region": region,
                "job": job
            }
        )
        
        # Wait for the job to complete
        result = operation.result()
        
        # Check if job completed successfully
        if result.status.state == dataproc_v1.JobStatus.State.DONE:
            logger.info(f"Job completed successfully")
            return True
        else:
            logger.error(f"Job failed with state {result.status.state}")
            return False
            
    except Exception as e:
        logger.error(f"Error submitting Spark job: {str(e)}")
        return False

@functions_framework.http
def submit_spark_job_http(request):
    """Cloud Function to submit Spark jobs"""
    try:
        request_json = request.get_json(silent=True)
        
        project_id = "static-bond-469907-a0"
        region = "us-central1"
        cluster_name = request_json.get('cluster_name', 'etl-cluster-temp')
        input_file = request_json['input_file']
        input_bucket = request_json['input_bucket']
        output_bucket = request_json['output_bucket']
        
        # Location of the Spark script in Cloud Storage
        spark_file = f"gs://{output_bucket}/spark/customer_transform.py"
        
        success = submit_spark_job(
            project_id,
            region,
            cluster_name,
            spark_file,
            input_file,
            input_bucket,
            output_bucket
        )
        
        if success:
            return json.dumps({
                'status': 'success',
                'message': 'Spark job completed successfully'
            })
        else:
            return json.dumps({
                'status': 'error',
                'message': 'Spark job failed'
            })
            
    except Exception as e:
        logger.error(f"Spark job function error: {str(e)}")
        return json.dumps({
            'status': 'error',
            'message': str(e)
        })
