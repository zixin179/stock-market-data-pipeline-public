import os
import boto3
import snowflake.connector
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta


MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "admin"
MINIO_SECRET_KEY = "password123"
BUCKET = "bronze-transaction"
LOCAL_DIR = "/tmp/minio_downloads" # local directory to store downloaded files temporarily
# airflow download data from minio and load to snowflake

SNOWFLAKE_USER = "YOUR USERNAME"
SNOWFLAKE_ACCOUNT = "YOUR ACCOUNT"
SNOWFLAKE_PASSWORD = "YOUR PASSWORD"
SNOWFLAKE_WAREHOUSE = "WAREHOUSE NAME"
SNOWFLAKE_DB = "YOUR DB NAME"
SNOWFLAKE_SCHEMA = "YOUR SCHEMA NAME"

def download_from_minio():
    os.makedirs(LOCAL_DIR, exist_ok=True) #create a directory called LOCAL_DIR if it doesn't exist
    s3 = boto3.client(
        's3',
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY
    ) # create a boto3 client to connect to minio using the provided credentials and endpoint

    # ==================== BEGIN CHANGE: read successfully loaded keys ====================
    # 查询成功入库记录；下载完成本身不代表入库成功。
    conn = snowflake.connector.connect(
        user=SNOWFLAKE_USER,
        account=SNOWFLAKE_ACCOUNT,
        password=SNOWFLAKE_PASSWORD,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DB,
        schema=SNOWFLAKE_SCHEMA,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT object_key FROM STOCKS_MDS.COMMON.INGESTED_FILES")
            processed_keys = {row[0] for row in cur.fetchall()}
    finally:
        conn.close()
    # ==================== END CHANGE ====================

    local_files = []
    # ==================== BEGIN CHANGE: paginate and skip successfully loaded files ====================
    # 分页解决 1,000 个文件的限制；processed_keys 负责跳过已成功入库的文件。
    paginator = s3.get_paginator("list_objects_v2")
    downloaded_count = 0
    skipped_count = 0
    for page in paginator.paginate(Bucket=BUCKET):
        for obj in page.get("Contents", []):
            key = obj['Key']
            # BEGIN CHANGE: checkpoints store timestamp.json without the symbol.
            if os.path.basename(key) in processed_keys:
                print(f"Already loaded, skipping: {key}")
                skipped_count += 1
                continue

            # BEGIN CHANGE: return the original list of local path strings.
            local_file = os.path.join(LOCAL_DIR, os.path.basename(key))
            s3.download_file(BUCKET, key, local_file)
            print(f"Downloaded {key} -> {local_file}")
            local_files.append(local_file)
            # END CHANGE
            downloaded_count += 1

    print(f"Download summary: downloaded={downloaded_count}, skipped={skipped_count}")
    # ==================== END CHANGE ====================
    return local_files 


def load_to_snowflake(**kwargs):
    # 从 XCom 取得下载文件的本地路径列表。
    local_files = kwargs["ti"].xcom_pull(
        task_ids="download_from_minio"
    )
    if not local_files:
        print("No files to load.")
        return
    
    conn = snowflake.connector.connect(
        user=SNOWFLAKE_USER,
        account=SNOWFLAKE_ACCOUNT,
        password=SNOWFLAKE_PASSWORD,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DB,
        schema=SNOWFLAKE_SCHEMA,
    )

    cur = conn.cursor()
    for f in local_files:
        cur.execute(f"PUT file://{f} @%bronze_stock_quotes_raw")
        print(f"Uploaded {f} to Snowflake stage")

    # ==================== BEGIN CHANGE: COPY 和处理记录一起提交 ====================
    cur.execute("BEGIN")
    try:
        cur.execute('''
            COPY INTO bronze_stock_quotes_raw
            FROM @%bronze_stock_quotes_raw
            FILE_FORMAT = (TYPE = 'JSON')
            ON_ERROR = 'CONTINUE'
        ''')
        print("COPY INTO executed")

        # 新增：只记录 COPY 确认加载成功的文件，格式为 timestamp.json。
        loaded_files = {
            os.path.basename(row[0])
            for row in cur.fetchall()
            if len(row) > 1 and row[1] == "LOADED"
        }
        for f in local_files:
            filename = os.path.basename(f)
            if filename + ".gz" in loaded_files:
                cur.execute(
                    "INSERT INTO STOCKS_MDS.COMMON.INGESTED_FILES (object_key) VALUES (%s)",
                    (filename,),
                )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()
    # ==================== END CHANGE ====================

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 12, 10),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}



with DAG(
    'minio_to_snowflake', 
    default_args=default_args,
    description='Download data from MinIO and load into Snowflake',
    schedule_interval='*/1 * * * *',  # every minute 分钟 小时 日期 月份 星期
    catchup=False,
    # BEGIN CHANGE: prevent overlapping runs from loading the same unrecorded key.
    max_active_runs=1,
    # END CHANGE
) as dag:

    download_task = PythonOperator(
        task_id='download_from_minio',
        python_callable=download_from_minio
    )

    load_task = PythonOperator(
        task_id='load_to_snowflake',
        python_callable=load_to_snowflake,
        provide_context=True
    )

    download_task >> load_task  # Set the order of execution: download first, then load
