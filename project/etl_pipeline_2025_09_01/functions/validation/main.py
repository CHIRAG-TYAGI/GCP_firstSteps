import functions_framework
from google.cloud import storage
import pandas as pd
import json
from jsonschema import validate
import logging
from flask import jsonify

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def validate_schema(data, schema):
    """Validate data against schema"""
    try:
        validate(instance=data, schema=schema)
        return True, None
    except Exception as e:
        logger.error(f"Schema validation error: {str(e)}")
        return False, str(e)

def validate_data_quality(df):
    """Validate data quality rules"""
    quality_issues = []
    
    # Check for null values
    null_counts = df.isnull().sum()
    if null_counts.any():
        quality_issues.append(f"Found null values: {null_counts[null_counts > 0].to_dict()}")
    
    # Check for duplicate records
    if df.duplicated().any():
        quality_issues.append(f"Found {df.duplicated().sum()} duplicate records")
    
    return len(quality_issues) == 0, quality_issues

@functions_framework.http
def validate_data(request):
    """Cloud Function to validate data files"""
    if request.method != 'POST':
        return jsonify({'error': 'Only POST method is supported'}), 405
        
    try:
        request_json = request.get_json(silent=True)
        if not request_json:
            return jsonify({'error': 'No JSON data provided'}), 400
            
        bucket_name = request_json.get('bucket')
        file_name = request_json.get('file')
        
        if not bucket_name or not file_name:
            return jsonify({'error': 'Missing required fields: bucket and file'}), 400
        
        # Initialize client
        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(file_name)
        
        if not blob.exists():
            return jsonify({'error': f'File not found: {file_name}'}), 404
        
        # Download and read file
        if file_name.endswith('.csv'):
            content = blob.download_as_string()
            df = pd.read_csv(pd.io.common.BytesIO(content))
        elif file_name.endswith('.json'):
            content = json.loads(blob.download_as_string())
            df = pd.DataFrame(content)
        else:
            return jsonify({
                'error': f'Unsupported file format: {file_name}'
            }), 400
        
        # Validate data quality
        quality_valid, issues = validate_data_quality(df)
        
        if not quality_valid:
            return jsonify({
                'status': 'error',
                'message': 'Data quality validation failed',
                'issues': issues
            }), 400
        
        return jsonify({
            'status': 'success',
            'message': 'Data validation passed',
            'rows': len(df)
        }), 200
        
    except Exception as e:
        logger.error(f"Validation function error: {str(e)}")
        return jsonify({
            'error': str(e)
        }), 500
