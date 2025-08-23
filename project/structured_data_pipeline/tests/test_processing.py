import unittest
import pandas as pd
import json
import sys
import os
from datetime import datetime

# Add the functions directory to Python path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'functions'))

from main import DataValidator, DataTransformer, BigQueryLoader

class TestDataProcessing(unittest.TestCase):
    
    @classmethod
    def setUpClass(cls):
        # Create test data
        cls.test_data = pd.DataFrame({
            'customer_id': ['C1', 'C2', 'C3', None, 'C5'],
            'first_name': ['John', 'Jane', 'Bob', 'Alice', 'Charlie'],
            'email': ['john@test.com', 'invalid_email', 'bob@test.com', None, 'charlie@test.com'],
            'age': [25, 30, None, 35, 40],
            'country': ['USA', 'UK', None, 'AUS', 'CAN']
        })
        
        # Load test schemas
        with open(os.path.join(os.path.dirname(__file__), '..', 'schemas', 'quality_rules.json')) as f:
            cls.quality_rules = json.load(f)
        
        with open(os.path.join(os.path.dirname(__file__), '..', 'schemas', 'table_schemas.json')) as f:
            cls.table_schemas = json.load(f)

    def test_schema_validation(self):
        """Test schema validation"""
        validator = DataValidator()
        
        # Test with valid schema
        expected_schema = {
            'customer_id': 'STRING',
            'first_name': 'STRING',
            'email': 'STRING'
        }
        
        self.assertTrue(validator.validate_schema(self.test_data, expected_schema))
        
        # Test with invalid schema
        invalid_schema = {
            'customer_id': 'STRING',
            'nonexistent_column': 'STRING'
        }
        
        with self.assertRaises(ValueError):
            validator.validate_schema(self.test_data, invalid_schema)

    def test_data_quality_validation(self):
        """Test data quality rules"""
        validator = DataValidator()
        
        # Test email format rule
        rules = [{
            'column': 'email',
            'rule': 'email_format',
            'check': lambda x: pd.notna(x) and '@' in str(x)
        }]
        
        is_valid, errors = validator.validate_data_quality(self.test_data, rules)
        self.assertFalse(is_valid)  # Should fail due to invalid email

    def test_data_cleaning(self):
        """Test data cleaning operations"""
        transformer = DataTransformer()
        
        cleaned_df = transformer.clean_data(self.test_data)
        
        # Check if nulls are handled
        self.assertEqual(cleaned_df['customer_id'].isna().sum(), 0)
        self.assertEqual(cleaned_df['country'].isna().sum(), 0)
        
        # Check if numeric nulls are replaced with 0
        self.assertEqual(cleaned_df['age'].isna().sum(), 0)
        
        # Check if string nulls are replaced with 'UNKNOWN'
        self.assertTrue('UNKNOWN' in cleaned_df['country'].values)

    def test_transformations(self):
        """Test custom transformations"""
        transformer = DataTransformer()
        
        # Test custom transformation
        def capitalize_names(df):
            df['first_name'] = df['first_name'].str.upper()
            return df
        
        transformed_df = transformer.transform_data(self.test_data, [capitalize_names])
        
        # Check if names are capitalized
        self.assertTrue(transformed_df['first_name'].str.isupper().all())

def run_tests():
    # Create test data files
    test_data = {
        'valid_customer.csv': pd.DataFrame({
            'customer_id': ['C1', 'C2'],
            'first_name': ['John', 'Jane'],
            'last_name': ['Doe', 'Smith'],
            'email': ['john@test.com', 'jane@test.com'],
            'registration_date': ['2025-01-01', '2025-01-02'],
            'country': ['USA', 'UK']
        }),
        'invalid_customer.csv': pd.DataFrame({
            'customer_id': [None, 'C2'],
            'first_name': ['John', 'Jane'],
            'email': ['invalid_email', None]
        })
    }
    
    # Save test files
    test_dir = os.path.join(os.path.dirname(__file__), 'test_data')
    os.makedirs(test_dir, exist_ok=True)
    
    for filename, df in test_data.items():
        df.to_csv(os.path.join(test_dir, filename), index=False)
    
    # Run tests
    unittest.main(argv=['first-arg-is-ignored'], exit=False)

if __name__ == '__main__':
    run_tests()
