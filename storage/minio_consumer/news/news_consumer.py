import json
import boto3
import pandas as pd
import time
from confluent_kafka import Consumer
from io import BytesIO
from datetime import datetime
from botocore.exceptions import ClientError

# 1. Konfigurasi Kafka & MinIO
kafka_conf = {
    'bootstrap.servers': 'kafka_broker:29092'.strip(),
    'group.id': 'news-storage-group', 
    'auto.offset.reset': 'earliest'
}

MINIO_URL = "http://172.18.0.4:9000".strip()

s3_client = boto3.client(
    's3',
    endpoint_url=MINIO_URL,
    aws_access_key_id='admin',
    aws_secret_access_key='password123',
    region_name='us-east-1'
)

BUCKET_NAME = 'crypto-data-lake'

def ensure_bucket_exists(bucket_name):
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        print(f"✅ Bucket '{bucket_name}' terdeteksi.")
    except ClientError:
        print(f"📦 Membuat bucket baru: '{bucket_name}'...")
        s3_client.create_bucket(Bucket=bucket_name)

def save_to_minio(df, filename):
    parquet_buffer = BytesIO()
    df.to_parquet(parquet_buffer, index=False)
    
    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=filename,
        Body=parquet_buffer.getvalue()
    )
    print(f"📰 Berita berhasil diarsipkan: {filename}")

# --- INISIALISASI ---
ensure_bucket_exists(BUCKET_NAME)
consumer = Consumer(kafka_conf)
consumer.subscribe(['raw.news.crypto'])

# Parameter Buffer News
buffer_news = []
BATCH_SIZE = 5       # Simpan jika sudah ada 5 artikel (sesuai pageSize di producer)
FLUSH_INTERVAL = 60  # MAKSIMAL tunggu 60 detik
last_flush_time = time.time()

print("📥 Consumer News aktif. Menunggu artikel terbaru...")

try:
    while True:
        msg = consumer.poll(1.0)
        
        if msg is not None:
            if msg.error():
                print(f"❌ Kafka Error: {msg.error()}")
            else:
                record = json.loads(msg.value().decode('utf-8'))
                
                # Ekstrak data utama
                news_data = {
                    "title": record['content']['title'],
                    "author": record['content']['author'],
                    "description": record['content']['description'],
                    "url": record['content']['url'],
                    "published_at": record['content']['published_at'],
                    "source_name": record['metadata']['source'],
                    "ingested_at": record['metadata']['ingested_at']
                }
                
                buffer_news.append(news_data)
                print(f"📥 Artikel Diterima: {news_data['title'][:40]}... (Buffer: {len(buffer_news)}/{BATCH_SIZE})")

        # --- LOGIKA FLUSHING (Penyelamat Berita) ---
        current_time = time.time()
        time_since_last_flush = current_time - last_flush_time

        if len(buffer_news) >= BATCH_SIZE or (time_since_last_flush >= FLUSH_INTERVAL and len(buffer_news) > 0):
            print(f"🚀 Mengarsipkan {len(buffer_news)} artikel ke MinIO...")
            
            df = pd.DataFrame(buffer_news)
            now = datetime.now()
            date_path = now.strftime("%Y/%m/%d")
            timestamp = now.strftime("%H%M%S")
            filename = f"raw/news_articles/{date_path}/news_{timestamp}.parquet"
            
            try:
                save_to_minio(df, filename)
                buffer_news = [] # Reset buffer
                last_flush_time = current_time
            except Exception as e:
                print(f"❌ Gagal arsip berita: {e}")

except KeyboardInterrupt:
    print("\n🛑 Consumer News dihentikan.")
finally:
    consumer.close()