import json
import boto3
import pandas as pd
from confluent_kafka import Consumer
from io import BytesIO
from datetime import datetime
from botocore.exceptions import ClientError

# 1. Konfigurasi Kafka & MinIO
kafka_conf = {
    'bootstrap.servers': 'kafka_broker:29092'.strip(),
    'group.id': 'news-storage-group', # Group ID khusus untuk berita
    'auto.offset.reset': 'earliest'
}

# Pakai IP Address langsung hasil docker inspect tadi
# Dan pastikan benar-benar bersih tanpa spasi
MINIO_URL = "http://172.18.0.4:9000".strip()

s3_client = boto3.client(
    's3',
    endpoint_url=MINIO_URL,
    aws_access_key_id='admin',
    aws_secret_access_key='password123',
    region_name='us-east-1' # Wajib ada
)

BUCKET_NAME = 'crypto-data-lake'

def ensure_bucket_exists(bucket_name):
    try:
        s3_client.head_bucket(Bucket=bucket_name)
    except ClientError:
        s3_client.create_bucket(Bucket=bucket_name)
        print(f"✅ Bucket '{bucket_name}' siap!")

def save_to_minio(df, filename):
    parquet_buffer = BytesIO()
    df.to_parquet(parquet_buffer, index=False)
    
    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=filename,
        Body=parquet_buffer.getvalue()
    )
    print(f"📰 Berita berhasil diarsipkan: {filename}")

# --- EKSEKUSI ---
ensure_bucket_exists(BUCKET_NAME)
consumer = Consumer(kafka_conf)
consumer.subscribe(['raw.news.crypto'])

print("📥 Consumer News aktif. Menunggu artikel terbaru...")

try:
    while True:
        msg = consumer.poll(1.0)
        
        if msg is None: continue
        if msg.error():
            print(f"❌ Kafka Error: {msg.error()}")
            continue

        # Ambil data artikel berita
        record = json.loads(msg.value().decode('utf-8'))
        
        # Ekstrak data utama dari struktur JSON berita
        news_data = {
            "title": record['content']['title'],
            "author": record['content']['author'],
            "description": record['content']['description'],
            "url": record['content']['url'],
            "published_at": record['content']['published_at'],
            "source_name": record['metadata']['source'],
            "ingested_at": record['metadata']['ingested_at']
        }

        df = pd.DataFrame([news_data])
        
        # Path folder khusus news_articles
        now = datetime.now()
        filename = f"raw/news_articles/{now.strftime('%Y/%m/%d')}/news_{now.strftime('%H%M%S')}.parquet"
        
        save_to_minio(df, filename)

except KeyboardInterrupt:
    print("\n🛑 Consumer News dihentikan.")
finally:
    consumer.close()