# Architecture Decision Record

## 1. Orchestration Layer Change
### Original Decision: Cloud Composer (Airflow)
### New Decision: Cloud Functions + Cloud Scheduler

#### Why Changed?
- **Cost Considerations**
  - Cloud Composer costs (~$250-300/month)
  - No free tier available for Cloud Composer
  - Project requirement to stay within GCP free tier limits

#### New Architecture Benefits
- **Cloud Functions + Cloud Scheduler**
  - Serverless, pay-per-use model
  - Free tier includes 2M invocations/month
  - Cloud Scheduler offers 3 free jobs/month
  - Better cost optimization for development/learning environments

#### Alternatives Considered:
1. **Original: Cloud Composer**
   - Pros:
     - Managed Airflow service
     - Rich ecosystem of operators
     - Built-in monitoring
   - Cons:
     - Expensive (~$250-300/month)
     - No free tier
     - Overkill for our current needs

2. **Cloud Run + Cloud Scheduler**
   - Pros:
     - Container-based
     - Free tier available
   - Cons:
     - More complex setup
     - Need to manage Airflow ourselves

3. **VM-based Airflow**
   - Pros:
     - Full control
     - Can use free tier e1-micro
   - Cons:
     - Infrastructure management overhead
     - Limited compute resources

### Current Architecture Components

1. **Orchestration Layer**
   - Cloud Functions for pipeline steps
   - Cloud Scheduler for scheduling
   - State management via Cloud Storage
   - Cost: Within free tier limits

2. **Processing Layer** (Unchanged)
   - Dataproc for PySpark jobs
   - Pay-per-use model
   - Short-lived clusters
   - Cost: Minimal, clusters deleted after jobs

3. **Storage Layer** (Unchanged)
   - Cloud Storage for files
   - BigQuery for data warehouse
   - Cost: Within free tier (5GB storage, 1TB queries)

## 2. Implementation Impact

### Changes to Pipeline Flow
1. **Original Flow**
   ```
   Airflow DAG → Dataproc → BigQuery
   ```

2. **New Flow**
   ```
   Cloud Scheduler → Cloud Function (Orchestrator)
   └→ Cloud Function (Validation)
   └→ Cloud Function (Dataproc Management)
   └→ Cloud Function (Load to BigQuery)
   ```

### Advantages of New Approach
1. **Cost Efficiency**
   - Pay only for actual execution time
   - Stays within free tier limits
   - No idle resource costs

2. **Simplicity**
   - Serverless architecture
   - Less infrastructure management
   - Easier to debug individual steps

3. **Scalability**
   - Auto-scaling built into Cloud Functions
   - No cluster management for orchestration
   - Pay only for what you use

### Technical Considerations
1. **State Management**
   - Use Cloud Storage for pipeline state
   - Store execution metadata in BigQuery
   - Track job progress via Cloud Functions

2. **Error Handling**
   - Retry logic in Cloud Functions
   - Error notifications via Cloud Pub/Sub
   - Logging to Cloud Logging

3. **Monitoring**
   - Cloud Monitoring metrics
   - Cloud Logging integration
   - Custom dashboards as needed

## 3. Future Considerations

### Potential Migration Path to Cloud Composer
If the project scales and budget becomes available:
1. Design pipeline to be orchestration-agnostic
2. Keep transformation logic separate from orchestration
3. Maintain DAG structure in code
4. Easy migration path to Cloud Composer
