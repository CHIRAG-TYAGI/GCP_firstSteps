import functions_framework
from google.cloud import dataproc_v1
from google.cloud import storage
import logging
import json

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def create_cluster(project_id, region, cluster_name, config):
    """Create a Dataproc cluster"""
    try:
        # Create the cluster client with specific region
        client_options = {"api_endpoint": f"{region}-dataproc.googleapis.com:443"}
        cluster_client = dataproc_v1.ClusterControllerClient(client_options=client_options)
        
        # Create the cluster config
        cluster_config = {
            "config_bucket": config.get('config_bucket', 'processed-data-bucket-2025'),
            "master_config": {
                "num_instances": 1,
                "machine_type_uri": "n1-standard-2",
                "disk_config": {
                    "boot_disk_type": "pd-standard",
                    "boot_disk_size_gb": 50
                }
            },
            "worker_config": {
                "num_instances": 2,
                "machine_type_uri": "n1-standard-2",
                "disk_config": {
                    "boot_disk_type": "pd-standard",
                    "boot_disk_size_gb": 50
                }
            },
            "software_config": {
                "image_version": "2.0-debian10"
            },
            "gce_cluster_config": {
                "zone_uri": f"projects/{project_id}/zones/{region}-a"
            }
        }
        
        # Create the cluster
        operation = cluster_client.create_cluster(
            request={
                "project_id": project_id,
                "region": region,
                "cluster": {
                    "project_id": project_id,
                    "cluster_name": cluster_name,
                    "config": cluster_config,
                }
            }
        )
        
        result = operation.result()
        logger.info(f"Cluster created successfully: {cluster_name}")
        return True
        
    except Exception as e:
        logger.error(f"Error creating cluster: {str(e)}")
        return False

def delete_cluster(project_id, region, cluster_name):
    """Delete a Dataproc cluster"""
    try:
        # Create the cluster client
        cluster_client = dataproc_v1.ClusterControllerClient()
        
        # Delete the cluster
        operation = cluster_client.delete_cluster(
            request={
                "project_id": project_id,
                "region": region,
                "cluster_name": cluster_name,
            }
        )
        
        result = operation.result()
        logger.info(f"Cluster deleted successfully: {cluster_name}")
        return True
        
    except Exception as e:
        logger.error(f"Error deleting cluster: {str(e)}")
        return False

@functions_framework.http
def manage_dataproc(request):
    """Cloud Function to manage Dataproc clusters"""
    try:
        # Set default response headers
        headers = {'Content-Type': 'application/json'}
        
        # Validate request
        if request.method != 'POST':
            return json.dumps({
                'status': 'error',
                'message': 'Only POST method is supported'
            }), 405, headers
            
        request_json = request.get_json(silent=True)
        if not request_json:
            return json.dumps({
                'status': 'error',
                'message': 'No JSON data provided'
            }), 400, headers

        # Get action from request
        action = request_json.get('action')
        if not action:
            return json.dumps({
                'status': 'error',
                'message': 'No action specified'
            }), 400, headers

        # Set project details
        project_id = "static-bond-469907-a0"
        region = "us-central1"
        cluster_name = "etl-cluster-temp"
        
        if action == "create":
            config = request_json.get('cluster_config', {
                'master_machine_type': 'n1-standard-2',
                'worker_machine_type': 'n1-standard-2',
                'num_workers': 2
            })
            
            success = create_cluster(project_id, region, cluster_name, config)
            if success:
                return (json.dumps({
                    'status': 'success',
                    'message': f'Cluster {cluster_name} created successfully',
                    'cluster_name': cluster_name
                }), 200, {'Content-Type': 'application/json'})
            else:
                return (json.dumps({
                    'status': 'error',
                    'message': f'Failed to create cluster {cluster_name}'
                }), 500, {'Content-Type': 'application/json'})
                
        elif action == "delete":
            success = delete_cluster(project_id, region, cluster_name)
            if success:
                return (json.dumps({
                    'status': 'success',
                    'message': f'Cluster {cluster_name} deleted successfully'
                }), 200, {'Content-Type': 'application/json'})
            else:
                return (json.dumps({
                    'status': 'error',
                    'message': f'Failed to delete cluster {cluster_name}'
                }), 500, {'Content-Type': 'application/json'})
                
        else:
            return (json.dumps({
                'status': 'error',
                'message': f'Invalid action: {action}'
            }), 400, {'Content-Type': 'application/json'})
            
    except Exception as e:
        logger.error(f"Dataproc management function error: {str(e)}")
        return (json.dumps({
            'status': 'error',
            'message': str(e)
        }), 500, {'Content-Type': 'application/json'})
