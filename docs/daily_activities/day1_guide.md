# Day 1: Foundation & Storage

## Learning Objectives
- Set up GCP environment
- Understand core storage services
- Create and manage basic data storage solutions
- Learn BigQuery fundamentals

## Detailed Activities

### 1. GCP Environment Setup
#### Tasks:
- Create GCP Free Trial Account
- Set up billing alerts
- Create first project
- Install and configure Google Cloud SDK
- Learn basic gcloud commands

#### GUI Steps:
1. Account Creation:
   - Visit cloud.google.com
   - Click "Get Started for Free"
   - Sign in with Google Account
   - Fill billing information (requires credit card, won't be charged)
   - Accept terms of service

2. Project Setup:
   - Go to Console Dashboard
   - Click "Select a project" → "New Project"
   - Enter project name: "data-engineering-practice"
   - Click "Create"

3. Billing Alert Setup:
   - Navigate to Billing
   - Select your billing account
   - Click "Budgets & alerts"
   - Create budget with $50 threshold
   - Set alert at 50% and 90% of budget

### 2. Cloud Storage Basics
#### Tasks:
- Create storage buckets
- Upload files
- Manage access controls
- Learn storage classes
- Practice gsutil commands

#### GUI Steps:
1. Bucket Creation:
   - Navigate to Cloud Storage
   - Click "Create Bucket"
   - Choose name: "[project-id]-data"
   - Select Region: "us-central1" (free tier)
   - Choose Standard storage class
   - Leave remaining defaults
   - Click "Create"

2. File Management:
   - Click bucket name
   - Click "Upload files"
   - Create folders: raw, processed, archive
   - Practice uploading/downloading files

### 3. BigQuery Fundamentals
#### Tasks:
- Create datasets
- Load sample data
- Write basic queries
- Understand pricing and optimization

#### GUI Steps:
1. Dataset Creation:
   - Navigate to BigQuery
   - Click project name
   - Click "Create Dataset"
   - Dataset ID: "ecommerce_data"
   - Data location: "us-central1"
   - Click "Create dataset"

2. Table Creation:
   - Click dataset
   - Click "Create Table"
   - Practice creating tables from schemas
   - Load sample data

## Alternative Approaches

### Storage Solutions
1. Cloud SQL
   - Pros: Managed relational database
   - Cons: More expensive, less scalable
   - Use case: Transactional data

2. Cloud Firestore
   - Pros: Real-time updates, NoSQL flexibility
   - Cons: Different pricing model
   - Use case: User sessions, real-time data

3. Cloud Spanner
   - Pros: Global scale, strong consistency
   - Cons: Expensive
   - Use case: Global applications

### Data Loading
1. Direct Upload
   - Pros: Simple, immediate
   - Cons: Not scalable
   - Use case: Small datasets

2. Cloud Storage Transfer
   - Pros: Scheduled, automated
   - Cons: Setup overhead
   - Use case: Regular data loads

3. Transfer Service
   - Pros: Managed transfers
   - Cons: Limited sources
   - Use case: Cloud-to-cloud migration

## Best Practices
1. Storage
   - Use appropriate storage classes
   - Implement lifecycle policies
   - Follow naming conventions
   - Set up proper IAM permissions

2. BigQuery
   - Partition tables when possible
   - Use clustering for frequently filtered columns
   - Preview queries before running
   - Set up table expiration

## Common Pitfalls
1. Storage
   - Choosing wrong storage class
   - Ignoring regional pricing
   - Not setting CORS policies
   - Incorrect public access

2. BigQuery
   - Not estimating query costs
   - Selecting all columns
   - Not using partitioning
   - Incorrect join conditions

## Hands-on Exercises
1. Storage Tasks:
   ```
   - Create three buckets with different storage classes
   - Upload sample data files
   - Practice gsutil commands
   - Set up lifecycle policy
   ```

2. BigQuery Tasks:
   ```
   - Create sample tables
   - Load data from Cloud Storage
   - Write basic SELECT queries
   - Practice data exports
   ```

## Success Criteria
- Created GCP account and project
- Set up billing alerts
- Created and managed Cloud Storage buckets
- Created BigQuery dataset and tables
- Successfully loaded and queried data
