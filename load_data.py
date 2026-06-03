import os
import sys
import logging
from google.cloud import bigquery
from google.oauth2 import service_account
from google.cloud.exceptions import NotFound

# Ensure project root is in the Python path for importing packages
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Constants
SERVICE_ACCOUNT_FILE = "service-account.json"
GCS_SOURCE_URI = "gs://ecommerce-data-lake-ullas/processed/*"
DATASET_NAME = "ecommerce_analytics"
TABLE_NAME = "sales_summary"

def get_bigquery_client() -> bigquery.Client:
    """
    Initializes and returns a BigQuery Client.
    Uses service-account.json if present; otherwise, falls back to Application Default Credentials (ADC).
    """
    if os.path.exists(SERVICE_ACCOUNT_FILE):
        logger.info(f"Authenticating using credentials from '{SERVICE_ACCOUNT_FILE}'...")
        credentials = service_account.Credentials.from_service_account_file(SERVICE_ACCOUNT_FILE)
        return bigquery.Client(credentials=credentials, project=credentials.project_id)
    else:
        logger.info("Service account file not found. Authenticating BigQuery using Application Default Credentials (gcloud CLI)...")
        return bigquery.Client()

def create_dataset_if_missing(client: bigquery.Client, dataset_id: str):
    """
    Creates the BigQuery dataset if it does not already exist.
    """
    try:
        client.get_dataset(dataset_id)
        logger.info(f"Dataset '{dataset_id}' already exists.")
    except NotFound:
        logger.info(f"Dataset '{dataset_id}' not found. Creating dataset...")
        dataset = bigquery.Dataset(dataset_id)
        dataset.location = "US"  # Default dataset location
        dataset = client.create_dataset(dataset, timeout=30)
        logger.info(f"Successfully created dataset '{dataset_id}'.")

def load_gcs_parquet_to_bigquery():
    """
    Loads Parquet files from GCS bucket into the target BigQuery table.
    """
    try:
        # 1. Initialize client
        client = get_bigquery_client()
        
        # 2. Build dataset and table path strings
        project_id = client.project
        dataset_id = f"{project_id}.{DATASET_NAME}"
        table_id = f"{dataset_id}.{TABLE_NAME}"
        
        # 3. Create dataset if missing
        create_dataset_if_missing(client, dataset_id)
        
        # 4. Configure load job parameters
        # BigQuery will automatically create the table during load if it is missing
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            autodetect=True  # Infers schema from the parquet source metadata
        )
        
        logger.info(f"Starting load job from GCS path: {GCS_SOURCE_URI} into table: {table_id}")
        
        # 5. Execute GCS to BigQuery Load Job
        load_job = client.load_table_from_uri(
            GCS_SOURCE_URI,
            table_id,
            job_config=job_config
        )
        
        logger.info("Job started. Awaiting completion...")
        load_job.result()  # Wait for the load job to complete
        
        # 6. Retrieve metrics and print results
        destination_table = client.get_table(table_id)
        logger.info("Load job completed successfully.")
        print("\n" + "="*50)
        print(f"Rows loaded in this batch: {load_job.output_rows}")
        print(f"Total rows now in table: {destination_table.num_rows}")
        print("="*50 + "\n")
        
    except FileNotFoundError as fnfe:
        logger.error(f"Configuration Error: {fnfe}")
    except Exception as e:
        logger.error(f"Failed to load data into BigQuery: {e}", exc_info=True)

if __name__ == "__main__":
    load_gcs_parquet_to_bigquery()
