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
    'group.id': 'exchange-storage-group', 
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
    """Memastikan 'Gudang' (Bucket) sudah tersedia"""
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
    print(f"💹 Kurs tersimpan: {filename}")

# --- INISIALISASI ---
ensure_bucket_exists(BUCKET_NAME)
consumer = Consumer(kafka_conf)
consumer.subscribe(['raw.exchange.rate'])

# Buffer khusus untuk data kurs (Low Frequency)
buffer_exchange = []
BATCH_SIZE = 1  # Langsung simpan begitu data masuk karena intervalnya 1 jam

print("📥 Consumer Exchange Rate aktif. Menunggu data kurs per jam...")



try:
    while True:
        msg = consumer.poll(1.0) # Tunggu pesan selama 1 detik
        
        if msg is not None:
            if msg.error():
                print(f"❌ Kafka Error: {msg.error()}")
            else:
                # 1. Decode & Flattening
                record = json.loads(msg.value().decode('utf-8'))
                
                flat_record = {
                    "base": record['data']['base'],
                    "idr": record['data']['rates']['IDR'],
                    "eur": record['data']['rates']['EUR'],
                    "sgd": record['data']['rates']['SGD'],
                    "api_updated_at": record['data']['last_updated_api'],
                    "ingested_at": record['metadata']['ingested_at']
                }
                
                buffer_exchange.append(flat_record)
                print(f"📥 Data Kurs Diterima: {flat_record['base']} -> IDR: {flat_record['idr']}")

        # 2. Logika Simpan (Langsung Flush jika ada data)
        if len(buffer_exchange) >= BATCH_SIZE:
            print(f"🚀 Memindahkan data kurs ke MinIO...")
            
            df = pd.DataFrame(buffer_exchange)
            now = datetime.now()
            date_path = now.strftime("%Y/%m/%d")
            timestamp = now.strftime("%H%M%S")
            filename = f"raw/exchange_rates/{date_path}/rate_{timestamp}.parquet"
            
            try:
                save_to_minio(df, filename)
                buffer_exchange = [] # Kosongkan buffer setelah berhasil
            except Exception as e:
                print(f"❌ Gagal upload Kurs: {e}. Data tertahan di memori.")

except KeyboardInterrupt:
    print("\n🛑 Consumer Exchange dihentikan.")
finally:
    consumer.close()