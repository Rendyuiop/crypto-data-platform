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
    'group.id': 'crypto-storage-group', 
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
        print(f"✅ Bucket '{bucket_name}' berhasil dibuat!")

def save_to_minio(df, filename):
    parquet_buffer = BytesIO()
    df.to_parquet(parquet_buffer, index=False)
    
    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=filename,
        Body=parquet_buffer.getvalue()
    )
    print(f"💾 File tersimpan: {filename}")

# --- INISIALISASI ---
ensure_bucket_exists(BUCKET_NAME)
consumer = Consumer(kafka_conf)
consumer.subscribe(['raw.crypto.price'])

# Parameter Kontrol Buffer
buffer_data = []
BATCH_SIZE = 10      # Simpan jika sudah ada 10 data
FLUSH_INTERVAL = 60  # ATAU simpan jika sudah lewat 60 detik
last_flush_time = time.time()

print("📥 Consumer Crypto aktif. Menunggu data dari Kafka...")



try:
    while True:
        msg = consumer.poll(1.0)
        
        if msg is not None:
            if msg.error():
                print(f"❌ Kafka Error: {msg.error()}")
            else:
                # Decode data JSON dan masukkan ke buffer
                record = json.loads(msg.value().decode('utf-8'))
                buffer_data.append(record)
                print(f"📥 Buffer: {len(buffer_data)}/{BATCH_SIZE} | {record.get('ticker')}")

        # --- LOGIKA FLUSHING (Penyelamat Data) ---
        current_time = time.time()
        time_since_last_flush = current_time - last_flush_time

        # Simpan jika buffer penuh ATAU sudah kelamaan nunggu
        if len(buffer_data) >= BATCH_SIZE or (time_since_last_flush >= FLUSH_INTERVAL and len(buffer_data) > 0):
            print(f"🚀 Memproses {len(buffer_data)} data ke MinIO...")
            
            df = pd.DataFrame(buffer_data)
            now = datetime.now()
            date_path = now.strftime("%Y/%m/%d")
            timestamp = now.strftime("%H%M%S")
            filename = f"raw/crypto_prices/{date_path}/data_{timestamp}.parquet"
            
            try:
                save_to_minio(df, filename)
                buffer_data = [] # Kosongkan buffer
                last_flush_time = current_time # Reset timer
            except Exception as e:
                print(f"❌ Gagal upload ke MinIO: {e}. Data tetap di buffer.")

except KeyboardInterrupt:
    print("\n🛑 Proses dihentikan oleh user.")
finally:
    consumer.close()