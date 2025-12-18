import os
import logging
from pathlib import Path
from datetime import datetime
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)

# S3 Configuration
BUCKET_NAME = "de-books-project"
S3_PREFIX = "raw/books/"

# Define BASE_DIR
# In Docker: /opt/airflow/scripts/upload_to_s3.py
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"

def upload_csv_to_s3(csv_file_path, aws_conn_id="aws_default"):
    """
    Upload CSV file to S3.
    
    Args:
        csv_file_path: Path to the local CSV file
        aws_conn_id: Airflow AWS connection ID
    
    Returns:
        str: S3 key where file was uploaded
    """
    try:
        s3_hook = S3Hook(aws_conn_id=aws_conn_id)
        
        # Create bucket if it doesn't exist
        try:
            if not s3_hook.check_for_bucket(BUCKET_NAME):
                s3_hook.create_bucket(bucket_name=BUCKET_NAME, region_name='ap-southeast-1')
                logging.info(f"Created S3 bucket: {BUCKET_NAME}")
        except Exception as e:
            logging.info(f"Bucket check/create: {e}")
        
        # Generate S3 key with timestamp
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        file_name = Path(csv_file_path).name
        s3_key = f"{S3_PREFIX}{timestamp}_{file_name}"
        
        # Upload file to S3
        s3_hook.load_file(
            filename=str(csv_file_path),
            key=s3_key,
            bucket_name=BUCKET_NAME,
            replace=True
        )
        
        logging.info(f"Successfully uploaded {csv_file_path} to s3://{BUCKET_NAME}/{s3_key}")
        return s3_key
        
    except Exception as e:
        logging.error(f"Failed to upload to S3: {str(e)}")
        raise

def run_upload(csv_file_path=None):
    """
    Entry point for upload.
    
    Args:
        csv_file_path: Optional path to CSV file. If not provided, will search for files.
    """
    # If specific file path provided, use it
    if csv_file_path and Path(csv_file_path).exists():
        csv_file = Path(csv_file_path)
        logging.info(f"Uploading specified file: {csv_file}")
    else:
        # Try to upload transformed file first, fallback to raw file
        transformed_file = DATA_DIR / "books_data_transformed.csv"
        raw_file = DATA_DIR / "books_data.csv"
        
        if transformed_file.exists():
            csv_file = transformed_file
            logging.info("Uploading transformed data file")
        elif raw_file.exists():
            csv_file = raw_file
            logging.info("Uploading raw data file")
        else:
            logging.error(f"No CSV file found in {DATA_DIR}")
            raise FileNotFoundError(f"No CSV file found in {DATA_DIR}")
    
    logging.info(f"Uploading file: {csv_file}")
    s3_key = upload_csv_to_s3(str(csv_file))
    logging.info(f"Upload completed. S3 key: {s3_key}")
    return s3_key

if __name__ == "__main__":
    run_upload()
