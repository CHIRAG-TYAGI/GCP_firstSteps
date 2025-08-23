import os
import json
import pandas as pd
from google.cloud import storage
from google.cloud import bigquery
from datetime import datetime
import logging
from io import StringIO

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize clients
storage_client = storage.Client()
bigquery_client = bigquery.Client()

class DataValidator:
    """Handles data validation logic"""
    
    @staticmethod
    def validate_schema(df, expected_schema):
        """Validate dataframe schema matches expected schema"""
        try:
            # Filter out internal columns from expected schema
            core_schema = {k: v for k, v in expected_schema.items() 
                         if k not in ['processed_timestamp']}
            
            # Check for required columns
            for col in core_schema.keys():
                if col not in df.columns:
                    raise ValueError(f"Missing required column: {col}")
            
            # Type validation could be added here
            return True
        except Exception as e:
            logger.error(f"Schema validation error: {str(e)}")
            raise

    @staticmethod
    def validate_data_quality(df, rules, strict_mode=False):
        """Apply data quality rules with optional strict mode"""
        errors = []
        warnings = []
        try:
            for rule in rules:
                column = rule['column']
                rule_type = rule['rule']
                severity = rule.get('severity', 'error')  # Default to error if not specified
                
                if rule_type == 'not_null':
                    if df[column].isnull().any():
                        if severity == 'error' or strict_mode:
                            errors.append(f"Null values found in column: {column}")
                        else:
                            warnings.append(f"Null values found in column: {column}")
                elif rule_type == 'email_format':
                    if not df[df[column].notna()][column].str.contains('@').all():
                        if severity == 'error' or strict_mode:
                            errors.append(f"Invalid email format in column: {column}")
                        else:
                            warnings.append(f"Invalid email format in column: {column}")
                elif rule_type == 'positive_amount':
                    if not (df[df[column].notna()][column] >= 0).all():
                        errors.append(f"Negative values found in column: {column}")
                # Add more rule types as needed
                
            return len(errors) == 0, errors, warnings
        except Exception as e:
            logger.error(f"Data quality validation error: {str(e)}")
            raise

class DataTransformer:
    """Handles data transformation logic"""
    
    @staticmethod
    def clean_data(df):
        """Basic data cleaning operations"""
        try:
            # Remove duplicates
            df = df.drop_duplicates()
            
            # Handle missing values
            numeric_columns = df.select_dtypes(include=['int64', 'float64']).columns
            df[numeric_columns] = df[numeric_columns].fillna(0).infer_objects(copy=False)
            
            categorical_columns = df.select_dtypes(include=['object']).columns
            df[categorical_columns] = df[categorical_columns].fillna('UNKNOWN').infer_objects(copy=False)
            
            return df
        except Exception as e:
            logger.error(f"Data cleaning error: {str(e)}")
            raise

    @staticmethod
    def transform_data(df, transformations):
        """Apply custom transformations"""
        try:
            for transform in transformations:
                df = transform(df)
            return df
        except Exception as e:
            logger.error(f"Data transformation error: {str(e)}")
            raise

class BigQueryLoader:
    """Handles BigQuery operations"""
    
    def __init__(self, project_id, dataset_id):
        logger.info(f"Initializing BigQueryLoader with project: {project_id}, dataset: {dataset_id}")
        self.project_id = project_id
        self.dataset_id = dataset_id

    def load_to_staging(self, df, table_name, source_file=None):
        """Load data to BigQuery staging table"""
        try:
            # Add metadata columns
            current_time = datetime.utcnow()
            df['processed_timestamp'] = current_time
            df['source_file'] = source_file
            df['batch_id'] = f"{source_file}_{current_time.strftime('%Y%m%d_%H%M%S')}"
            
            # Create staging table name
            staging_table = f"{self.project_id}.{self.dataset_id}.staging_{table_name}"
            
            # Configure the load job with schema enforcement
            job_config = bigquery.LoadJobConfig(
                write_disposition="WRITE_APPEND",
                schema_update_options=[
                    bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION
                ]
            )
            
            try:
                # Convert all datetime columns to timezone-naive
                for col in df.select_dtypes(include=['datetime64[ns]']).columns:
                    df[col] = df[col].dt.tz_localize(None)
                
                job = bigquery_client.load_table_from_dataframe(
                    df, staging_table, job_config=job_config
                )
                job.result()  # Wait for the job to complete
                
            except ValueError as e:
                if "pyarrow" in str(e):
                    logger.info("Falling back to CSV upload method")
                    # Save to temporary CSV with explicit date formatting
                    temp_file = f"/tmp/{table_name}.csv"
                    df.to_csv(temp_file, index=False, date_format='%Y-%m-%d %H:%M:%S')
                    
                    # Load CSV to BigQuery with explicit schema
                    with open(temp_file, "rb") as f:
                        job = bigquery_client.load_table_from_file(
                            f, staging_table, 
                            job_config=bigquery.LoadJobConfig(
                                source_format=bigquery.SourceFormat.CSV,
                                write_disposition="WRITE_APPEND",
                                schema_update_options=[
                                    bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION
                                ]
                            )
                        )
                        job.result()
                    
                    # Clean up temp file
                    os.remove(temp_file)
                else:
                    raise
            
            logger.info(f"Loaded {len(df)} rows to {staging_table}")
            return staging_table
            
        except Exception as e:
            logger.error(f"BigQuery load error: {str(e)}")
            raise

    def move_to_production(self, staging_table, prod_table):
        """Move data from staging to production using MERGE for deduplication"""
        try:
            # Create production table if it doesn't exist
            create_table_query = f"""
            CREATE TABLE IF NOT EXISTS `{self.project_id}.{self.dataset_id}.{prod_table}`
            AS SELECT * FROM `{staging_table}` WHERE 1=0
            """
            
            create_job = bigquery_client.query(create_table_query)
            create_job.result()
            
            # Move data from staging to production using MERGE
            merge_query = f"""
            MERGE INTO `{self.project_id}.{self.dataset_id}.{prod_table}` T
            USING (
                SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY customer_id 
                    ORDER BY processed_timestamp DESC
                ) as rn
                FROM `{staging_table}`
            ) S
            ON T.customer_id = S.customer_id
            WHEN MATCHED AND S.rn = 1 THEN
                UPDATE SET
                    first_name = S.first_name,
                    last_name = S.last_name,
                    email = S.email,
                    registration_date = S.registration_date,
                    country = S.country,
                    processed_timestamp = S.processed_timestamp,
                    source_file = S.source_file,
                    batch_id = S.batch_id
            WHEN NOT MATCHED BY TARGET AND S.rn = 1 THEN
                INSERT (
                    customer_id, first_name, last_name, email, 
                    registration_date, country, processed_timestamp,
                    source_file, batch_id
                )
                VALUES (
                    customer_id, first_name, last_name, email,
                    registration_date, country, processed_timestamp,
                    source_file, batch_id
                )
            """
            
            job = bigquery_client.query(merge_query)
            job.result()
            
            # Log the number of affected rows
            count_query = f"""
            SELECT COUNT(*) as cnt FROM `{staging_table}`
            """
            count_job = bigquery_client.query(count_query)
            count_result = count_job.result()
            row_count = next(count_result).cnt
            
            logger.info(f"Processed {row_count} rows from {staging_table} to {prod_table}")
            
            # Clear staging table
            clear_query = f"""
            TRUNCATE TABLE `{staging_table}`
            """
            clear_job = bigquery_client.query(clear_query)
            clear_job.result()
            logger.info(f"Cleared staging table {staging_table}")
            
        except Exception as e:
            logger.error(f"Production table load error: {str(e)}")
            raise

def process_file(event, context):
    """Cloud Function entry point"""
    try:
        # Get file information
        bucket_name = event['bucket']
        file_name = event['name']
        
        # Skip .keep files and validate file path
        if file_name.endswith('.keep'):
            logger.info(f"Skipping .keep file: {file_name}")
            return
            
        # Ensure the file is in the correct input folder
        if not file_name.startswith('input/'):
            logger.error(f"Invalid file path: {file_name}. Files must be in the 'input/' folder.")
            return

        # Extract just the filename without the input/ prefix for table naming
        base_file_name = os.path.basename(file_name)
        
        # Log the event details
        logger.info(f"Received event: {event}")
        logger.info(f"File to process: {file_name}")
        logger.info(f"Processing file: {bucket_name}/{file_name}")
        
        # Get file from Cloud Storage
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(file_name)
        
        # Check if file exists
        if not blob.exists():
            logger.error(f"File does not exist: {bucket_name}/{file_name}")
            return
            
        # Check file extension
        supported_extensions = ['.csv', '.json']
        file_ext = os.path.splitext(base_file_name)[1].lower()
        if file_ext not in supported_extensions:
            logger.error(f"Unsupported file type: {base_file_name}. Supported types: {', '.join(supported_extensions)}")
            return
            
        # Determine file type and read accordingly
        try:
            logger.info(f"Downloading file: {bucket_name}/{file_name}")
            content = blob.download_as_string()
            content_str = content.decode('utf-8')
            logger.info(f"Successfully downloaded {len(content_str)} bytes")
            
            if file_ext == '.csv':
                logger.info("Parsing CSV file")
                df = pd.read_csv(StringIO(content_str))
            else:  # .json
                logger.info("Parsing JSON file")
                df = pd.read_json(StringIO(content_str))
                
            logger.info(f"Successfully loaded dataframe with {len(df)} rows and {len(df.columns)} columns")
            
        except UnicodeDecodeError as e:
            logger.error(f"Error decoding file {file_name}. File may not be UTF-8 encoded: {str(e)}")
            return
        except Exception as e:
            logger.error(f"Error reading file {file_name}: {str(e)}")
            return
                
        # Process the file
        try:
            # Convert date columns to datetime with error handling
            date_columns = ['registration_date', 'order_date', 'delivery_date']
            for col in date_columns:
                if col in df.columns:
                    try:
                        df[col] = pd.to_datetime(df[col], errors='coerce')
                        # Fill NaT values with None for BigQuery compatibility
                        df[col] = df[col].astype(object).where(df[col].notna(), None)
                    except Exception as e:
                        logger.warning(f"Error converting {col} to datetime: {str(e)}")
            
            # Initialize components
            validator = DataValidator()
            transformer = DataTransformer()
            loader = BigQueryLoader(os.getenv('PROJECT_ID'), os.getenv('DATASET_ID'))
            
            # Define schema and rules inline for now
            expected_schema = {
                'customer_id': 'string',
                'first_name': 'string',
                'last_name': 'string',
                'email': 'string',
                'registration_date': 'datetime',
                'country': 'string'
            }
            
            quality_rules = [
                {'column': 'customer_id', 'rule': 'not_null', 'severity': 'error'},
                {'column': 'email', 'rule': 'email_format', 'severity': 'warning'},
                {'column': 'first_name', 'rule': 'not_null', 'severity': 'warning'},
                {'column': 'country', 'rule': 'not_null', 'severity': 'warning'}
            ]
            
            # Add uppercase transformation
            def uppercase_names(df):
                df['first_name'] = df['first_name'].str.upper()
                df['last_name'] = df['last_name'].str.upper()
                return df
            
            transformations = [uppercase_names]
            
            # Validate schema
            validator.validate_schema(df, expected_schema)
            
            # Clean data first
            df = transformer.clean_data(df)
            
            # Validate data quality after cleaning
            is_valid, errors, warnings = validator.validate_data_quality(df, quality_rules, strict_mode=False)
            
            # Log warnings but don't fail
            if warnings:
                logger.warning(f"Data quality warnings: {warnings}")
            
            # Only fail on errors in strict mode
            if not is_valid:
                logger.error(f"Data quality errors: {errors}")
                if os.getenv('STRICT_MODE', 'false').lower() == 'true':
                    raise ValueError(f"Data quality validation failed: {errors}")
                    
            # If we got here, processing was successful
            return True
                    
        except Exception as e:
            logger.error(f"Error processing file {file_name}: {str(e)}")
            # Move file to error folder on processing failure
            error_blob = bucket.blob(f"error/{base_file_name}")
            bucket.copy_blob(blob, bucket, error_blob.name)
            logger.info(f"Moved {file_name} to error/{base_file_name}")
            return False
        
        # Apply transformations
        df = transformer.transform_data(df, transformations)
        
        # Load to staging
        table_name = file_name.split('/')[-1].split('.')[0]
        staging_table = loader.load_to_staging(df, table_name)
        
        # Move to production
        loader.move_to_production(staging_table, f"prod_{table_name}")
        
        try:
            # Load to staging
            logger.info(f"Loading data to staging table")
            table_name = os.path.splitext(base_file_name)[0]
            staging_table = loader.load_to_staging(df, table_name)
            
            # Move to production
            logger.info(f"Moving data to production table")
            loader.move_to_production(staging_table, f"prod_{table_name}")
            
            # Move file to processed folder after successful data load
            processed_name = file_name.replace('input/', 'processed/')
            processed_blob = bucket.blob(processed_name)
            bucket.copy_blob(blob, bucket, processed_name)
            logger.info(f"Moved {file_name} to {processed_name}")
            
            # Delete original file only after successful copy
            blob.delete()
            logger.info(f"Successfully processed file: {file_name}")
            
        except Exception as e:
            logger.error(f"Error processing file {file_name}: {str(e)}")
            # Move to error folder
            error_name = file_name.replace('input/', 'error/')
            bucket.copy_blob(blob, bucket, error_name)
            logger.info(f"Moved {file_name} to {error_name}")
            raise
        
    except Exception as e:
        logger.error(f"Error processing file {file_name}: {str(e)}")
        
        # Move failed file to error folder
        try:
            error_name = file_name.replace('input/', 'error/')
            error_blob = bucket.blob(error_name)
            error_blob.upload_from_string(content)  # Use the content we already have
            blob.delete()
            
            # Log error details to a separate file
            error_log = {
                'file_name': file_name,
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            }
            
            error_log_blob = bucket.blob(f"error_logs/{file_name}.error.json")
            error_log_blob.upload_from_string(
                json.dumps(error_log),
                content_type='application/json'
            )
            
        except Exception as log_error:
            logger.error(f"Error handling failed file: {str(log_error)}")
        
        raise
