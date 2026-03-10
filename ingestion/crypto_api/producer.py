import json
import time
import requests
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic, NewPartitions
from datetime import datetime

# --- CONFIG TELEGRAM ---
TELEGRAM_TOKEN = "8571331821:AAHFGPPA85wDgLf53BUhj4l95NLqSLRd8js"
CHAT_ID = "1341833843"
LAST_ALERT_TIME = 0
ALERT_INTERVAL = 300 

def send_telegram_alert(message):
    global LAST_ALERT_TIME
    current_time = time.time()
    if current_time - LAST_ALERT_TIME > ALERT_INTERVAL:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
        text = f"🚨 *KAFKA CRYPTO ALERT* 🚨\n\n📌 *Status:* {message}\n🕒 *Waktu:* {datetime.now().strftime('%H:%M:%S')}"
        payload = {"chat_id": CHAT_ID, "text": text, "parse_mode": "Markdown"}
        try:
            requests.post(url, json=payload, timeout=5)
            LAST_ALERT_TIME = current_time
        except Exception as e:
            print(f"⚠️ Gagal kirim Telegram: {e}")

# 1. Konfigurasi Kafka
conf = {
    'bootstrap.servers': 'kafka_broker:29092',
    'client.id': 'crypto-producer-v1',
    'queue.buffering.max.messages': 1000000,
    'linger.ms': 500 
}

TOPIC_NAME = 'raw.crypto.price'

# 2. Fungsi ENSURE: Cek & Tambah Partisi (Tanpa Hapus Data)
def ensure_3_partitions(topic_name):
    admin_client = AdminClient({'bootstrap.servers': conf['bootstrap.servers']})
    
    try:
        metadata = admin_client.list_topics(timeout=10)
        
        # JIKA TOPIC BELUM ADA
        if topic_name not in metadata.topics:
            print(f"📡 Topic {topic_name} belum ada. Membuat baru (3 Partisi)...")
            new_topic = NewTopic(topic_name, num_partitions=3, replication_factor=1)
            fs = admin_client.create_topics([new_topic])
            for topic, f in fs.items():
                f.result()
                print(f"✅ Topic {topic} berhasil dibuat.")
        
        # JIKA TOPIC SUDAH ADA
        else:
            current_parts = len(metadata.topics[topic_name].partitions)
            print(f"🔍 Topic {topic_name} ditemukan dengan {current_parts} partisi.")
            
            if current_parts < 3:
                print(f"🆙 Menambah partisi dari {current_parts} ke 3...")
                new_parts = [NewPartitions(topic_name, 3)]
                fs = admin_client.create_partitions(new_parts)
                for topic, f in fs.items():
                    f.result()
                    print(f"✅ Partisi {topic} berhasil ditingkatkan menjadi 3.")
            else:
                print(f"✅ Kapasitas partisi sudah memadai (>= 3).")

    except Exception as e:
        msg = f"Gagal mengelola infrastruktur Kafka: {e}"
        print(f"❌ {msg}")
        send_telegram_alert(msg)

# Jalankan pengecekan infrastruktur
ensure_3_partitions(TOPIC_NAME)
producer = Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        msg_err = f"Kafka Delivery failed: {err}"
        print(f"❌ {msg_err}")
        send_telegram_alert(msg_err)
    else:
        now = datetime.now().strftime("%H:%M:%S")
        print(f"✅ [{now}] {msg.key().decode('utf-8')} -> P[{msg.partition()}]")

def fetch_top_10_crypto():
    url = "https://api.coingecko.com/api/v3/simple/price"
    crypto_ids = ['bitcoin', 'ethereum', 'tether', 'solana', 'binancecoin', 'ripple', 'cardano', 'dogecoin', 'polkadot', 'chainlink']
    params = {
        'ids': ','.join(crypto_ids), 'vs_currencies': 'usd',
        'include_market_cap': 'true', 'include_24hr_vol': 'true',
        'include_24hr_change': 'true', 'include_last_updated_at': 'true'
    }
    try:
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        return response.json()
    except Exception as e:
        msg_err = f"API Error (CoinGecko): {e}"
        print(f"⚠️ {msg_err}")
        send_telegram_alert(msg_err)
        return None

print(f"🚀 Ingestion Active: 30s interval...")
try:
    while True:
        raw_data = fetch_top_10_crypto()
        if raw_data:
            for coin_id, metrics in raw_data.items():
                payload = {
                    "coin_id": coin_id,
                    "price_usd": metrics.get("usd"),
                    "market_cap": metrics.get("usd_market_cap"),
                    "volume_24h": metrics.get("usd_24h_vol"),
                    "change_24h": metrics.get("usd_24h_change"),
                    "last_updated": metrics.get("last_updated_at"),
                    "ingested_at": int(time.time())
                }
                producer.produce(topic=TOPIC_NAME, key=coin_id, value=json.dumps(payload), callback=delivery_report)
            producer.flush()
        time.sleep(30)
except KeyboardInterrupt:
    print("\n🛑 Ingestion stopped.")