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
    'group.id': 'crypto-storage-group', # ID unik agar tidak bentrok dengan consumer lain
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
    """Memastikan 'Gudang' (Bucket) sudah tersedia sebelum menyimpan data"""
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        print(f"✅ Bucket '{bucket_name}' terdeteksi.")
    except ClientError:
        print(f"📦 Membuat bucket baru: '{bucket_name}'...")
        s3_client.create_bucket(Bucket=bucket_name)
        print(f"✅ Bucket '{bucket_name}' berhasil dibuat!")

def save_to_minio(df, filename):
    """Mengubah DataFrame menjadi Parquet dan menguploadnya"""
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

print("📥 Consumer Crypto aktif. Menunggu data dari Kafka...")

try:
    buffer_data = []
    while True:
        msg = consumer.poll(1.0) # Tunggu pesan selama 1 detik
        
        if msg is None:
            continue
        if msg.error():
            print(f"❌ Kafka Error: {msg.error()}")
            continue

        # Decode data JSON
        record = json.loads(msg.value().decode('utf-8'))
        buffer_data.append(record)

        # BATCHING: Simpan setiap 10 pesan koin (agar tidak terlalu banyak file kecil)
        if len(buffer_data) >= 10:
            df = pd.DataFrame(buffer_data)
            
            # Metadata untuk folder (Partisi Tanggal)
            now = datetime.now()
            date_path = now.strftime("%Y/%m/%d")
            timestamp = now.strftime("%H%M%S")
            
            filename = f"raw/crypto_prices/{date_path}/data_{timestamp}.parquet"
            
            save_to_minio(df, filename)
            buffer_data = [] # Kosongkan buffer setelah simpan

except KeyboardInterrupt:
    print("\n🛑 Proses dihentikan oleh user.")
finally:
    consumer.close()