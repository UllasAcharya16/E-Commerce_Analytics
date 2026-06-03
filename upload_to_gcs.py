import os
import sys
import logging
from google.cloud import storage
from google.oauth2 import service_account

# Ensure project root is in the Python path
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Constants
SERVICE_ACCOUNT_FILE = "service-account.json"
LOCAL_OUTPUT_DIR = "./output"
GCS_BUCKET_NAME = "ecommerce-data-lake-ullas"
GCS_PREFIX = "processed"

def get_storage_client() -> storage.Client:
    """
    Initializes and returns a Google Cloud Storage Client.
    Uses service-account.json if present; otherwise, falls back to Application Default Credentials (ADC).
    """
    if os.path.exists(SERVICE_ACCOUNT_FILE):
        logger.info(f"Authenticating GCS using credentials from '{SERVICE_ACCOUNT_FILE}'...")
        credentials = service_account.Credentials.from_service_account_file(SERVICE_ACCOUNT_FILE)
        return storage.Client(credentials=credentials, project=credentials.project_id)
    else:
        logger.info("Service account file not found. Authenticating GCS using Application Default Credentials (gcloud CLI)...")
        return storage.Client()

def upload_parquet_files():
    """
    Scans the local source directory recursively and uploads all Parquet files to the GCS bucket.
    """
    try:
        # 1. Verify local output directory exists
        if not os.path.exists(LOCAL_OUTPUT_DIR):
            logger.warning(
                f"Local directory '{LOCAL_OUTPUT_DIR}' does not exist. "
                f"No files to upload. Run the stream processor first to generate parquet output."
            )
            return

        # 2. Initialize GCS client and bucket
        client = get_storage_client()
        bucket = client.bucket(GCS_BUCKET_NAME)
        
        # Check if the bucket is accessible
        if not bucket.exists():
            raise ValueError(f"GCS Bucket '{GCS_BUCKET_NAME}' does not exist or you lack permission to read it.")
            
        logger.info(f"Scanning '{LOCAL_OUTPUT_DIR}' recursively for parquet files...")
        
        uploaded_count = 0
        
        # 3. Recursively traverse local output directory
        for root, _, files in os.walk(LOCAL_OUTPUT_DIR):
            for file in files:
                if file.endswith('.parquet'):
                    local_file_path = os.path.join(root, file)
                    
                    # Compute relative path to preserve partitioning structure (e.g. category=Electronics)
                    relative_path = os.path.relpath(local_file_path, LOCAL_OUTPUT_DIR)
                    
                    # Construct destination blob name, replacing windows backslashes
                    gcs_blob_name = os.path.join(GCS_PREFIX, relative_path).replace("\\", "/")
                    
                    logger.info(f"Uploading: {local_file_path} -> gs://{GCS_BUCKET_NAME}/{gcs_blob_name}")
                    
                    # Upload file to GCS
                    blob = bucket.blob(gcs_blob_name)
                    blob.upload_from_filename(local_file_path)
                    uploaded_count += 1

        print("\n" + "="*50)
        print(f"Total Parquet files uploaded to GCS: {uploaded_count}")
        print("="*50 + "\n")
        
    except FileNotFoundError as fnfe:
        logger.error(f"Configuration Error: {fnfe}")
    except Exception as e:
        logger.error(f"Failed to upload files to GCS: {e}", exc_info=True)

if __name__ == "__main__":
    upload_parquet_files()
