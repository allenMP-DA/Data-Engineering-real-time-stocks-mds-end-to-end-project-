# pip install kafka-python
# pip install dbt-core
# pip install dbt-snowflake
# pip install boto3
# pip install -r requirements.txt
# pip install apache-airflow
import os
import boto3
import snowflake.connector
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
BUCKET = "bronze-transactions"
LOCAL_DIR = "/tmp/minio_downloads"  # use absolute path for Airflow

SNOWFLAKE_USER = "USER"
SNOWFLAKE_PASSWORD = "PASSWORD"
SNOWFLAKE_ACCOUNT = "ACCOUNT"
SNOWFLAKE_WAREHOUSE = "COMPUTE_WH"
SNOWFLAKE_DB = "STOCKS_MDS"
SNOWFLAKE_SCHEMA = "COMMON"


def download_from_minio():
    os.makedirs(LOCAL_DIR, exist_ok=True)
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )
    objects = s3.list_objects_v2(Bucket=BUCKET).get("Contents", [])
    local_files = []  # Create Empty list
    for obj in objects:
        key = obj["Key"]  # Key = file path in S3 eg. stocks/aapl.json
        local_file = os.path.join(LOCAL_DIR, os.path.basename(key))
        s3.download_file(BUCKET, key, local_file)
        print(f"Downloaded {key} -> {local_file}")
        local_files.append(local_file)
    return local_files


# Loading data to snowflake
def load_to_snowflake(**kwargs):
    ti = kwargs["ti"]
    local_files = ti.xcom_pull(task_ids="download_minio") or []
    print("DEBUG local_files:", local_files)
    if not local_files:
        print("No files to load.")
        return

    conn = snowflake.connector.connect(
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        account=SNOWFLAKE_ACCOUNT,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DB,
        schema=SNOWFLAKE_SCHEMA,
    )
    cur = conn.cursor()

    for f in local_files:
        cur.execute(f"PUT file://{f} @%bronze_stocks_quotes_raw")
        print(f"Uploaded {f} to Snowflake stage")

    cur.execute("""
        COPY INTO bronze_stocks_quotes_raw
        FROM @%bronze_stocks_quotes_raw
        FILE_FORMAT = (TYPE=JSON)
    """)
    print("COPY INTO executed")

    cur.close()
    conn.close()


## AIRFLOW
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2025, 9, 9),  # you can change it to the present time
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}
# python_callable are from the def that were made: def load_to_snowflake(**kwargs): , def download_from_minio():
with DAG(
    "minio_to_snowflake",
    default_args=default_args,
    schedule="*/1 * * * *",  # every 1 minutes
    catchup=False,
) as dag:
    task1 = PythonOperator(
        task_id="download_minio",
        python_callable=download_from_minio,
    )

    task2 = PythonOperator(
        task_id="load_snowflake",
        python_callable=load_to_snowflake,
    )

    task1 >> task2
