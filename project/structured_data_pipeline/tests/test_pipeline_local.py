import os
import sys
import pandas as pd
from google.cloud import storage
from google.cloud import bigquery
import json

# Add the functions directory to Python path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'functions'))

from main import DataValidator, DataTransformer, BigQueryLoader

def test_local_pipeline():
    """Test the entire pipeline locally"""
    try:
        print("Starting local pipeline test...")
        
        # 1. Load test data
        test_file = os.path.join(os.path.dirname(__file__), 'test_data', 'test_customers.csv')
        df = pd.read_csv(test_file)
        print(f"Loaded test data: {len(df)} rows")
        
        # 2. Load schemas and rules
        with open(os.path.join(os.path.dirname(__file__), '..', 'schemas', 'table_schemas.json')) as f:
            schemas = json.load(f)
            customers_schema = schemas['customers']
        
        with open(os.path.join(os.path.dirname(__file__), '..', 'schemas', 'quality_rules.json')) as f:
            rules = json.load(f)
            customers_rules = rules['customers']
        
        print("Loaded schemas and rules")
        
        # 3. Test validation
        validator = DataValidator()
        print("\nTesting schema validation...")
        try:
            validator.validate_schema(df, customers_schema)
            print("✓ Schema validation passed")
        except Exception as e:
            print(f"✗ Schema validation failed: {str(e)}")
        
        print("\nTesting data quality...")
        try:
            is_valid, errors, warnings = validator.validate_data_quality(df, customers_rules)
            if warnings:
                print(f"⚠ Data quality warnings: {warnings}")
            if is_valid:
                print("✓ Data quality validation passed")
            else:
                print(f"✗ Data quality validation failed: {errors}")
        except Exception as e:
            print(f"✗ Data quality validation error: {str(e)}")
        
        # 4. Test transformations
        transformer = DataTransformer()
        print("\nTesting data cleaning...")
        try:
            cleaned_df = transformer.clean_data(df)
            print("✓ Data cleaning completed")
            print(f"Original null count: {df.isnull().sum().sum()}")
            print(f"After cleaning null count: {cleaned_df.isnull().sum().sum()}")
        except Exception as e:
            print(f"✗ Data cleaning failed: {str(e)}")
        
        # 5. Custom transformations test
        print("\nTesting custom transformations...")
        def capitalize_names(df):
            df['first_name'] = df['first_name'].str.upper()
            df['last_name'] = df['last_name'].str.upper()
            return df
        
        try:
            transformed_df = transformer.transform_data(cleaned_df, [capitalize_names])
            print("✓ Custom transformations completed")
            print("Sample transformed names:")
            print(transformed_df[['first_name', 'last_name']].head())
        except Exception as e:
            print(f"✗ Transformations failed: {str(e)}")
        
        # 6. Test BigQuery loading (if credentials are available)
        print("\nTesting BigQuery connection...")
        try:
            project_id = os.getenv('PROJECT_ID')
            dataset_id = os.getenv('DATASET_ID')
            
            if project_id and dataset_id:
                loader = BigQueryLoader(project_id, dataset_id)
                print(f"✓ BigQuery loader initialized for project: {project_id}")
            else:
                print("⚠ Skipping BigQuery test - no credentials")
        except Exception as e:
            print(f"✗ BigQuery setup failed: {str(e)}")
        
        print("\nLocal pipeline test completed!")
        
    except Exception as e:
        print(f"\n❌ Pipeline test failed: {str(e)}")
        raise

if __name__ == '__main__':
    test_local_pipeline()
