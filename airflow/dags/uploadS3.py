from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import sys
import os
from pathlib import Path

# Add scripts directory to Python path
# In Docker: /opt/airflow/dags/uploadS3.py -> /opt/airflow/scripts
AIRFLOW_HOME = Path("/opt/airflow")
SCRIPTS_DIR = AIRFLOW_HOME / "scripts"
DATA_DIR = AIRFLOW_HOME / "data"

sys.path.insert(0, str(SCRIPTS_DIR))

# Import functions
try:
    from crawl_api import run_crawl
    from upload_to_s3 import run_upload
except ImportError as e:
    print(f"Warning: Could not import modules: {e}")
    # Placeholder functions for DAG parsing
    def run_crawl(): pass
    def run_upload(file_path=None): return "s3://bucket/key"

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 12, 17),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'crawl_books_to_s3_v3',
    default_args=default_args,
    description='Crawl books data and upload to S3 (Transform will be handled by AWS Glue)',
    schedule_interval='@daily',  # Run daily
    catchup=False,
    tags=['books', 'crawl', 's3', 'glue'],
)

# Task 1: Crawl data and save to CSV locally
def crawl_data_task():
    """Task to crawl books data and save to local CSV."""
    print("Starting crawl task...")
    run_crawl()
    print("Crawl task completed!")

crawl_task = PythonOperator(
    task_id='crawl_books_data',
    python_callable=crawl_data_task,
    dag=dag,
)

# Task 2: Upload raw CSV to S3 (Transform will be done by AWS Glue)
def upload_to_s3_task():
    """Task to upload raw CSV to S3."""
    print("Starting S3 upload task...")
    raw_csv = DATA_DIR / "books_data.csv"
    
    if not raw_csv.exists():
        raise FileNotFoundError(f"Raw CSV not found: {raw_csv}")
    
    # Upload raw CSV to S3 (AWS Glue will transform it later)
    s3_key = run_upload(str(raw_csv))
    print(f"Upload task completed! File uploaded to: {s3_key}")
    print(f"Note: Data transformation will be handled by AWS Glue ETL")
    return s3_key

upload_task = PythonOperator(
    task_id='upload_to_s3',
    python_callable=upload_to_s3_task,
    dag=dag,
)

# Set task dependencies: crawl -> upload (transform by AWS Glue)
crawl_task >> upload_task