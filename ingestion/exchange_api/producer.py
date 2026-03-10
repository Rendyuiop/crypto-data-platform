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
    """Kirim notifikasi ke bot @skrt1231 jika terjadi error"""
    global LAST_ALERT_TIME
    current_time = time.time()
    
    if current_time - LAST_ALERT_TIME > ALERT_INTERVAL:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
        text = f"🚨 *EXCHANGE PIPELINE ALERT* 🚨\n\n📌 *Status:* {message}\n🕒 *Waktu:* {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        
        payload = {"chat_id": CHAT_ID, "text": text, "parse_mode": "Markdown"}
        try:
            requests.post(url, json=payload, timeout=5)
            LAST_ALERT_TIME = current_time
        except Exception as e:
            print(f"⚠️ Gagal kirim Telegram: {e}")

# 1. Konfigurasi Kafka
conf = {
    'bootstrap.servers': 'kafka_broker:29092',
    'client.id': 'exchange-producer-v1',
    'linger.ms': 0 
}

TOPIC_NAME = 'raw.exchange.rate'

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
        msg = f"Gagal audit infrastruktur Exchange: {e}"
        print(f"❌ {msg}")
        send_telegram_alert(msg)

# Jalankan audit infrastruktur sebelum mulai
ensure_3_partitions(TOPIC_NAME)

producer = Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        msg_err = f"Kafka Exchange Delivery failed: {err}"
        print(f"❌ {msg_err}")
        send_telegram_alert(msg_err)
    else:
        now = datetime.now().strftime("%H:%M:%S")
        print(f"✅ [{now}] Kurs USD terupdate dikirim ke {msg.topic()} P[{msg.partition()}]")

def fetch_exchange_rate():
    """Mengambil kurs USD ke IDR, EUR, dan SGD"""
    url = "https://open.er-api.com/v6/latest/USD"
    try:
        response = requests.get(url, timeout=15)
        response.raise_for_status()
        data = response.json()
        rates = data.get("rates", {})
        return {
            "base": "USD",
            "rates": {
                "IDR": rates.get("IDR"),
                "EUR": rates.get("EUR"),
                "SGD": rates.get("SGD")
            },
            "last_updated_api": data.get("time_last_update_unix")
        }
    except Exception as e:
        msg_err = f"API Error (Exchange Rate): {e}"
        print(f"⚠️ {msg_err}")
        send_telegram_alert(msg_err)
        return None

# 3. Main Loop
print("🚀 Ingestion Exchange Rate Active (Interval: 1 Jam)...")
try:
    while True:
        raw_rates = fetch_exchange_rate()
        
        if raw_rates:
            payload = {
                "metadata": {
                    "source": "exchangerate_api",
                    "ingested_at": int(time.time())
                },
                "data": raw_rates
            }

            producer.produce(
                topic=TOPIC_NAME,
                key='USD_BASE',
                value=json.dumps(payload),
                callback=delivery_report
            )
            producer.flush()

        # Tunggu 1 jam (3600 detik)
        time.sleep(3600)

except KeyboardInterrupt:
    print("\n🛑 Ingestion exchange dihentikan.")