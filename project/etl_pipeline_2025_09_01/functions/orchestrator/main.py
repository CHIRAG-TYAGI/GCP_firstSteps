import os
import json
import yaml
import asyncio
import aiohttp
import logging
import functions_framework
from datetime import datetime
from typing import Dict, Any, Optional
from google.cloud import storage
from pythonjsonlogger import jsonlogger

# Configure logging
logger = logging.getLogger()
logHandler = logging.StreamHandler()
formatter = jsonlogger.JsonFormatter()
logHandler.setFormatter(formatter)
logger.addHandler(logHandler)
logger.setLevel(logging.INFO)

class PipelineState:
    """Manages the state of the ETL pipeline"""
    VALID_STATES = ['INITIALIZED', 'VALIDATING', 'PROCESSING', 'LOADING', 'COMPLETED', 'FAILED']
    
    def __init__(self):
        self.current_state = 'INITIALIZED'
        self.start_time = datetime.utcnow()
        self.state_history = [(self.start_time, self.current_state)]
    
    def transition_to(self, new_state: str) -> None:
        """Transition to a new state"""
        if new_state not in self.VALID_STATES:
            raise ValueError(f"Invalid state: {new_state}")
        
        self.current_state = new_state
        self.state_history.append((datetime.utcnow(), new_state))
        logger.info(f"Pipeline state transitioned to: {new_state}")
    
    def get_duration(self) -> float:
        """Get the duration of the pipeline run in seconds"""
        return (datetime.utcnow() - self.start_time).total_seconds()
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert state to dictionary for storage"""
        return {
            'current_state': self.current_state,
            'start_time': self.start_time.isoformat(),
            'state_history': [(dt.isoformat(), state) for dt, state in self.state_history],
            'duration_seconds': self.get_duration()
        }

class Pipeline:
    """Main pipeline orchestrator"""
    def __init__(self, event: Dict[str, Any], context: Any):
        self.event = event
        self.context = context
        self.state = PipelineState()
        
        # Configuration
        self.project_id = "static-bond-469907-a0"
        self.region = "us-central1"
        self.config = {
            'functions': {
                'validation_url': f"https://{self.region}-{self.project_id}.cloudfunctions.net/validate-data",
                'dataproc_url': f"https://{self.region}-{self.project_id}.cloudfunctions.net/manage-dataproc",
                'spark_job_url': f"https://{self.region}-{self.project_id}.cloudfunctions.net/submit-spark-job",
                'bigquery_url': f"https://{self.region}-{self.project_id}.cloudfunctions.net/load-bigquery"
            },
            'storage': {
                'raw_bucket': 'raw-data-bucket-2025',
                'processed_bucket': 'processed-data-bucket-2025',
                'archive_bucket': 'archive-data-bucket-2025',
                'state_folder': 'pipeline_state'
            },
            'dataproc': {
                'cluster_name': 'etl-cluster-temp'
            },
            'bigquery': {
                'dataset_id': 'etl_pipeline_data',
                'tables': {}
            }
        }
        
    async def _make_request(self, url: str, data: Dict[str, Any]) -> Dict[str, Any]:
        """Make HTTP request to another Cloud Function"""
        async with aiohttp.ClientSession() as session:
            try:
                async with session.post(url, json=data) as response:
                    if response.status != 200:
                        error_text = await response.text()
                        raise RuntimeError(f"Request failed with status {response.status}: {error_text}")
                    return await response.json()
            except Exception as e:
                logger.error(f"Request failed: {str(e)}")
                raise e
    
    async def _save_state(self) -> None:
        """Save pipeline state to Cloud Storage"""
        client = storage.Client()
        bucket = client.bucket(self.config['storage']['processed_bucket'])
        state_blob = bucket.blob(
            f"{self.config['storage']['state_folder']}/pipeline_state_{self.state.start_time.isoformat()}.json"
        )
        state_blob.upload_from_string(
            json.dumps(self.state.to_dict()),
            content_type='application/json'
        )
    
    async def validate_data(self) -> bool:
        """Trigger data validation"""
        self.state.transition_to('VALIDATING')
        response = await self._make_request(
            self.config['functions']['validation_url'],
            {'bucket': self.event['data']['bucket'], 'file': self.event['data']['name']}
        )
        return response['status'] == 'success'
    
    async def process_data(self) -> bool:
        """Trigger data processing with Dataproc"""
        self.state.transition_to('PROCESSING')
        
        # Start Dataproc cluster
        response = await self._make_request(
            self.config['functions']['dataproc_url'],
            {
                'action': 'create',
                'cluster_config': self.config['dataproc']
            }
        )
        
        if response['status'] != 'success':
            return False
        
        # Submit Spark job
        response = await self._make_request(
            self.config['functions']['spark_job_url'],
            {
                'input_file': self.event['data']['name'],
                'input_bucket': self.event['data']['bucket'],
                'output_bucket': self.config['storage']['processed_bucket']
            }
        )
        
        # Delete cluster after job completion
        await self._make_request(
            self.config['functions']['dataproc_url'],
            {'action': 'delete'}
        )
        
        return response['status'] == 'success'
    
    async def load_to_bigquery(self) -> bool:
        """Load processed data to BigQuery"""
        self.state.transition_to('LOADING')
        response = await self._make_request(
            self.config['functions']['bigquery_url'],
            {
                'bucket': self.config['storage']['processed_bucket'],
                'dataset': self.config['bigquery']['dataset_id'],
                'tables': self.config['bigquery']['tables']
            }
        )
        return response['status'] == 'success'
    
    async def execute(self) -> bool:
        """Execute the pipeline"""
        try:
            # Validate data
            if not await self.validate_data():
                raise RuntimeError("Data validation failed")
            
            # Process data
            if not await self.process_data():
                raise RuntimeError("Data processing failed")
            
            # Load to BigQuery
            if not await self.load_to_bigquery():
                raise RuntimeError("BigQuery loading failed")
            
            self.state.transition_to('COMPLETED')
            await self._save_state()
            return True
            
        except Exception as e:
            logger.error(f"Pipeline failed: {str(e)}")
            self.state.transition_to('FAILED')
            await self._save_state()
            return False

@functions_framework.cloud_event
def orchestrate_pipeline(cloud_event):
    """Cloud Function entry point for Cloud Storage trigger"""
    try:
        # Extract event data from storage trigger
        event_data = {
            'data': {
                'bucket': cloud_event.data['bucket'],
                'name': cloud_event.data['name']
            }
        }
        
        logger.info(f"Pipeline triggered for file: {event_data['data']['name']}")
        
        # Run the pipeline
        result = asyncio.run(Pipeline(event_data, None).execute())
        return "Pipeline execution completed successfully" if result else "Pipeline execution failed"
    except Exception as e:
        logger.error(f"Pipeline execution failed: {str(e)}")
        raise
        raise
