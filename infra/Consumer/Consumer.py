import json
import time
import boto3
from kafka import KafkaConsumer

s3 = boto3.client(
    's3',
    endpoint_url = "http://localhost:9002",
    aws_access_key_id = "admin",
    aws_secret_access_key = "password123"
)

bucket_name = "bronze-transaction"

consumer = KafkaConsumer(
    'stock-quotes', #topic created in kafka
    bootstrap_servers = "localhost:29092",
    enable_auto_commit = True, # to automatically commit offsets after consuming messages
    group_id = "bronze-consumer", 
    auto_offset_reset="earliest", # to start consuming from the earliest message if no offset is found for the consumer group
    value_deserializer = lambda v: json.loads(v.decode('utf-8'))
)

print("Consumer is streaming and saving data to S3...")

for message in consumer:
    record = message.value
    symbol = record.get('symbol')
    ts = record.get('fetched_at', int(time.time()))
    key = f"{symbol}/{ts}.json"  # S3 object key format: symbol/timestamp.json

    #uploading to s3 bucket
    s3.put_object(
        Bucket = bucket_name,
        Key = key,
        Body = json.dumps(record), #convert the record to a JSON string before uploading
        ContentType = 'application/json'
    )
    print(f"Saved record for {symbol} → s3://{bucket_name}/{key}")