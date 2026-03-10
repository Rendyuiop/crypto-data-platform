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
    'group.id': 'exchange-storage-group', # Berbeda dengan crypto-group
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
        print(f"✅ Bucket '{bucket_name}' berhasil dibuat!")

def save_to_minio(df, filename):
    parquet_buffer = BytesIO()
    df.to_parquet(parquet_buffer, index=False)
    
    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=filename,
        Body=parquet_buffer.getvalue()
    )
    print(f"💹 Kurs tersimpan: {filename}")

# --- EKSEKUSI ---
ensure_bucket_exists(BUCKET_NAME)
consumer = Consumer(kafka_conf)
consumer.subscribe(['raw.exchange.rate'])

print("📥 Consumer Exchange Rate aktif. Menunggu data kurs...")

try:
    while True:
        msg = consumer.poll(1.0)
        
        if msg is None: continue
        if msg.error():
            print(f"❌ Kafka Error: {msg.error()}")
            continue

        # Ambil data kurs
        record = json.loads(msg.value().decode('utf-8'))
        
        # Karena data exchange rate berbentuk nested (data -> rates), 
        # kita ratakan (flatten) agar format Parquet-nya bagus
        flat_record = {
            "base": record['data']['base'],
            "idr": record['data']['rates']['IDR'],
            "eur": record['data']['rates']['EUR'],
            "sgd": record['data']['rates']['SGD'],
            "api_updated_at": record['data']['last_updated_api'],
            "ingested_at": record['metadata']['ingested_at']
        }

        df = pd.DataFrame([flat_record])
        
        # Path folder khusus exchange_rates
        now = datetime.now()
        filename = f"raw/exchange_rates/{now.strftime('%Y/%m/%d')}/rate_{now.strftime('%H%M%S')}.parquet"
        
        save_to_minio(df, filename)

except KeyboardInterrupt:
    print("\n🛑 Consumer Exchange dihentikan.")
finally:
    consumer.close()