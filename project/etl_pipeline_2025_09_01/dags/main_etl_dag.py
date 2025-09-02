"""
Main ETL Pipeline DAG
This DAG orchestrates the entire ETL process, including:
- Data validation
- PySpark transformations
- BigQuery loading
- Error handling and notifications
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocDeleteClusterOperator,
    DataprocSubmitJobOperator
)
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCreateEmptyTableOperator,
    BigQueryInsertJobOperator
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectsWithPrefixExistenceSensor
from airflow.operators.python import PythonOperator
from airflow.models import Variable
import yaml
import os

# Load configuration
with open('config/pipeline_config.yaml') as f:
    config = yaml.safe_load(f)

# DAG default arguments
default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

# Create DAG
with DAG(
    'main_etl_pipeline',
    default_args=default_args,
    description='Main ETL pipeline for data processing',
    schedule_interval='0 2 * * *',  # Run daily at 2 AM
    start_date=datetime(2025, 9, 1),
    catchup=False,
    tags=['etl', 'production'],
) as dag:

    # Check for input data
    check_input_data = GCSObjectsWithPrefixExistenceSensor(
        task_id='check_input_data',
        bucket=config['storage']['raw_bucket'],
        prefix='input/',
        google_cloud_conn_id='google_cloud_default',
    )

    # Create Dataproc cluster
    create_cluster = DataprocCreateClusterOperator(
        task_id='create_cluster',
        project_id=config['project']['id'],
        cluster_name=config['dataproc']['cluster_name'],
        num_workers=config['dataproc']['num_workers'],
        zone=config['project']['zone'],
        region=config['project']['region'],
    )

    # Submit PySpark jobs
    submit_customer_job = DataprocSubmitJobOperator(
        task_id='process_customer_data',
        project_id=config['project']['id'],
        region=config['project']['region'],
        job={
            'reference': {'project_id': config['project']['id']},
            'placement': {'cluster_name': config['dataproc']['cluster_name']},
            'pyspark_job': {
                'main_python_file_uri': f"gs://{config['storage']['processed_bucket']}/scripts/customer_transform.py",
                'args': [
                    '--input_path', f"gs://{config['storage']['raw_bucket']}/input/customers/",
                    '--output_path', f"gs://{config['storage']['processed_bucket']}/output/customers/",
                ]
            }
        }
    )

    # Load to BigQuery
    load_to_bigquery = GCSToBigQueryOperator(
        task_id='load_to_bigquery',
        bucket=config['storage']['processed_bucket'],
        source_objects=['output/customers/*.parquet'],
        destination_project_dataset_table=f"{config['project']['id']}.{config['bigquery']['processed_dataset']}.customers",
        write_disposition='WRITE_APPEND',
        source_format='PARQUET',
        autodetect=True,
    )

    # Delete cluster
    delete_cluster = DataprocDeleteClusterOperator(
        task_id='delete_cluster',
        project_id=config['project']['id'],
        cluster_name=config['dataproc']['cluster_name'],
        region=config['project']['region'],
        trigger_rule='all_done',  # Run even if upstream fails
    )

    # Define task dependencies
    check_input_data >> create_cluster >> submit_customer_job >> load_to_bigquery >> delete_cluster
