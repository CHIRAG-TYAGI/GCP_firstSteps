"""
Customer Data Transformation Script
This script handles the transformation of customer data using PySpark.
It includes:
- Data validation
- Cleansing
- Format standardization
- Deduplication
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, upper, trim, when, current_timestamp, 
    regexp_replace, sha2, concat
)
from pyspark.sql.types import (
    StructType, StructField, StringType, 
    TimestampType, BooleanType
)
import argparse
import yaml
import logging

def create_spark_session():
    """Initialize Spark session with appropriate configurations"""
    return (SparkSession.builder
            .appName("CustomerDataTransformation")
            .config("spark.sql.broadcastTimeout", "600")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.shuffle.partitions", "200")
            .getOrCreate())

def load_schema():
    """Load schema definition from configuration"""
    with open("schemas/table_schemas.yaml") as f:
        schemas = yaml.safe_load(f)
        return schemas['customers']

def validate_schema(df, schema):
    """Validate dataframe against expected schema"""
    for column, dtype in schema.items():
        if column not in df.columns:
            raise ValueError(f"Missing required column: {column}")
        # Additional type validation could be added here
    return True

def clean_customer_data(df):
    """Apply cleaning transformations to customer data"""
    return df.withColumn(
        "email", trim(lower(col("email")))
    ).withColumn(
        "first_name", trim(initcap(col("first_name")))
    ).withColumn(
        "last_name", trim(initcap(col("last_name")))
    ).withColumn(
        "phone", regexp_replace(col("phone"), "[^0-9+]", "")
    ).withColumn(
        "updated_timestamp", current_timestamp()
    )

def deduplicate_customers(df):
    """Remove duplicate customer records keeping the latest version"""
    window_spec = Window.partitionBy("customer_id").orderBy(col("updated_timestamp").desc())
    return df.withColumn(
        "row_number", row_number().over(window_spec)
    ).filter(
        col("row_number") == 1
    ).drop("row_number")

def main():
    parser = argparse.ArgumentParser(description='Process customer data')
    parser.add_argument('--input_path', required=True, help='Input data path')
    parser.add_argument('--output_path', required=True, help='Output data path')
    args = parser.parse_args()

    # Initialize Spark
    spark = create_spark_session()
    logging.info("Spark session created")

    try:
        # Read input data
        df = spark.read.parquet(args.input_path)
        logging.info(f"Read {df.count()} records from {args.input_path}")

        # Validate schema
        schema = load_schema()
        validate_schema(df, schema)
        logging.info("Schema validation passed")

        # Clean and transform data
        df_cleaned = clean_customer_data(df)
        logging.info("Data cleaning completed")

        # Remove duplicates
        df_final = deduplicate_customers(df_cleaned)
        logging.info(f"Deduplication complete. Final record count: {df_final.count()}")

        # Write output
        df_final.write.mode("overwrite").parquet(args.output_path)
        logging.info(f"Data written to {args.output_path}")

    except Exception as e:
        logging.error(f"Error processing data: {str(e)}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
