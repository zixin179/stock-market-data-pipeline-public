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

    objects = s3.list_objects_v2(Bucket=BUCKET).get('Contents', []) 
    local_files = []
    for obj in objects:
        key = obj['Key']
        local_file = os.path.join(LOCAL_DIR,
                                  os.path.basename(key)) #the last part of the key (filename) is used to create the local path
        s3.download_file(BUCKET, key, local_file) #download the file from minio to local file
        print(f"Downloaded {key} -> {local_file}")
        local_files.append(local_file)
    return local_files 


def load_to_snowflake(**kwargs):
    kwargs["ti"]
    local_files = kwargs["ti"].xcom_pull(
        task_ids="download_from_minio"
        ) #pull the list of downloaded files from the previous task
    #airflow save the list of downloaded files to xcom 
    if not local_files:
        print("No files to load.")
        return
    
    conn = snowflake.connector.connect(
        user=SNOWFLAKE_USER,
        account=SNOWFLAKE_ACCOUNT,
        password=SNOWFLAKE_PASSWORD,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DB,
        schema=SNOWFLAKE_SCHEMA
        )

    cur = conn.cursor()
    for f in local_files:
        cur.execute(f"PUT file://{f} @%bronze_stock_quotes_raw")
        #PUT command uploads the file to the Snowflake stage  
        print(f"Uploaded {f} to Snowflake stage") # @%tablename

    cur.execute('''
    
        COPY INTO bronze_stock_quotes_raw
        FROM @%bronze_stock_quotes_raw
        FILE_FORMAT = (TYPE = 'JSON')
        ON_ERROR = 'CONTINUE'

    ''')
    print("COPY INTO executed") 

    cur.close() #close the cursor after executing the commands
    conn.close() #close the connection to Snowflake after all operations are done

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
    catchup=False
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



        