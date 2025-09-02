"""
Monitoring DAG
This DAG handles monitoring of the ETL pipeline, including:
- Data quality metrics
- Pipeline performance metrics
- Error reporting and alerting
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.models import Variable
import yaml
import logging

# Load configuration
with open('config/pipeline_config.yaml') as f:
    config = yaml.safe_load(f)

def check_data_freshness():
    """Check if data in tables is up to date"""
    bq_hook = BigQueryHook()
    for table in ['customers', 'orders', 'products']:
        query = f"""
        SELECT COUNT(*) as count
        FROM `{config['project']['id']}.{config['bigquery']['processed_dataset']}.{table}`
        WHERE DATE(updated_timestamp) = CURRENT_DATE()
        """
        result = bq_hook.get_first(query)
        if result['count'] == 0:
            logging.warning(f"No updates today for table {table}")

def check_data_quality():
    """Run data quality checks"""
    bq_hook = BigQueryHook()
    with open('config/quality_rules.yaml') as f:
        rules = yaml.safe_load(f)
    
    for table, table_rules in rules['tables'].items():
        for rule in table_rules['rules']:
            if rule['rule'] == 'not_null':
                query = f"""
                SELECT COUNT(*) / NULLIF(COUNT(DISTINCT {rule['column']}), 0) as null_ratio
                FROM `{config['project']['id']}.{config['bigquery']['processed_dataset']}.{table}`
                """
                result = bq_hook.get_first(query)
                if result['null_ratio'] > rules['thresholds']['max_null_percentage']:
                    logging.error(f"High null ratio in {table}.{rule['column']}")

def check_pipeline_performance():
    """Monitor pipeline performance metrics"""
    # Check processing times
    query = """
    SELECT AVG(TIMESTAMP_DIFF(end_time, start_time, SECOND)) as avg_duration
    FROM `{project}.{dataset}.pipeline_metrics`
    WHERE DATE(start_time) = CURRENT_DATE()
    """
    bq_hook = BigQueryHook()
    result = bq_hook.get_first(query)
    if result['avg_duration'] > config['processing']['timeout_seconds']:
        logging.warning(f"Pipeline performance degraded: {result['avg_duration']} seconds")

# DAG default arguments
default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Create DAG
with DAG(
    'monitoring_pipeline',
    default_args=default_args,
    description='Monitor ETL pipeline health',
    schedule_interval='0 * * * *',  # Run hourly
    start_date=datetime(2025, 9, 1),
    catchup=False,
    tags=['monitoring'],
) as dag:

    check_freshness = PythonOperator(
        task_id='check_data_freshness',
        python_callable=check_data_freshness,
    )

    check_quality = PythonOperator(
        task_id='check_data_quality',
        python_callable=check_data_quality,
    )

    check_performance = PythonOperator(
        task_id='check_pipeline_performance',
        python_callable=check_pipeline_performance,
    )

    # Set task dependencies
    check_freshness >> check_quality >> check_performance
