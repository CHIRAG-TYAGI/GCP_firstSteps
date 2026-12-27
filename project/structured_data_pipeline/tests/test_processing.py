"""Fixed unit tests for DataValidator and DataTransformer in structured_data_pipeline."""

import json
import os
import sys
import unittest
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "functions"))

from main import DataTransformer, DataValidator  # noqa: E402


class TestDataProcessing(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.test_data = pd.DataFrame(
            {
                "customer_id": ["C1", "C2", "C3", None, "C5"],
                "first_name": ["John", "Jane", "Bob", "Alice", "Charlie"],
                "email": ["john@test.com", "invalid_email", "bob@test.com", None, "charlie@test.com"],
                "age": [25, 30, None, 35, 40],
                "country": ["USA", "UK", None, "AUS", "CAN"],
            }
        )

        with open(os.path.join(os.path.dirname(__file__), "..", "schemas", "quality_rules.json"), encoding="utf-8") as f:
            cls.quality_rules = json.load(f)

        with open(os.path.join(os.path.dirname(__file__), "..", "schemas", "table_schemas.json"), encoding="utf-8") as f:
            cls.table_schemas = json.load(f)

    def test_schema_validation(self):
        validator = DataValidator()
        expected_schema = {"customer_id": "STRING", "first_name": "STRING", "email": "STRING"}
        self.assertTrue(validator.validate_schema(self.test_data, expected_schema))

        invalid_schema = {"customer_id": "STRING", "nonexistent_column": "STRING"}
        with self.assertRaises(ValueError):
            validator.validate_schema(self.test_data, invalid_schema)

    def test_data_quality_validation(self):
        validator = DataValidator()
        rules = [{"column": "email", "rule": "email_format", "severity": "error"}]
        is_valid, errors, warnings = validator.validate_data_quality(self.test_data, rules)
        self.assertFalse(is_valid)
        self.assertEqual(len(errors), 1)
        self.assertEqual(warnings, [])

    def test_data_cleaning(self):
        transformer = DataTransformer()
        cleaned_df = transformer.clean_data(self.test_data)

        self.assertEqual(cleaned_df["customer_id"].isna().sum(), 0)
        self.assertEqual(cleaned_df["country"].isna().sum(), 0)
        self.assertEqual(cleaned_df["age"].isna().sum(), 0)
        self.assertIn("UNKNOWN", cleaned_df["country"].values)
        self.assertEqual(self.test_data["age"].isna().sum(), 1)

    def test_transformations(self):
        transformer = DataTransformer()

        def capitalize_names(df):
            out = df.copy()
            out["first_name"] = out["first_name"].str.upper()
            return out

        transformed_df = transformer.transform_data(self.test_data, [capitalize_names])
        self.assertTrue(transformed_df["first_name"].str.isupper().all())


if __name__ == "__main__":
    unittest.main()
