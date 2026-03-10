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
    """Kirim notifikasi ke bot @skrt1231"""
    global LAST_ALERT_TIME
    current_time = time.time()
    
    if current_time - LAST_ALERT_TIME > ALERT_INTERVAL:
        url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
        text = f"🚨 *NEWS PIPELINE ALERT* 🚨\n\n📌 *Status:* {message}\n🕒 *Waktu:* {datetime.now().strftime('%H:%M:%S')}"
        
        payload = {"chat_id": CHAT_ID, "text": text, "parse_mode": "Markdown"}
        try:
            requests.post(url, json=payload, timeout=5)
            LAST_ALERT_TIME = current_time
        except Exception as e:
            print(f"⚠️ Gagal kirim Telegram: {e}")

# 1. Konfigurasi Kafka
conf = {
    'bootstrap.servers': 'kafka_broker:29092',
    'client.id': 'news-producer-v1',
    'linger.ms': 1000  
}

TOPIC_NAME = 'raw.news.crypto'
API_KEY = "2476a433e637462d980c0d46b8399933"

# 2. Fungsi ENSURE: Cek & Tambah Partisi (Aman untuk Data)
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
                print(f"✅ Kapasitas partisi {topic_name} sudah OK (>= 3).")

    except Exception as e:
        msg = f"Gagal audit infrastruktur News: {e}"
        print(f"❌ {msg}")
        send_telegram_alert(msg)

# Jalankan pengecekan infrastruktur
ensure_3_partitions(TOPIC_NAME)

producer = Producer(conf)

def delivery_report(err, msg):
    if err is not None:
        msg_err = f"Kafka News Delivery failed: {err}"
        print(f"❌ {msg_err}")
        send_telegram_alert(msg_err)
    else:
        now = datetime.now().strftime("%H:%M:%S")
        print(f"✅ [{now}] Berita dikirim ke P[{msg.partition()}]")

def fetch_crypto_news():
    """Mengambil berita terbaru seputar Bitcoin & Ethereum"""
    url = f"https://newsapi.org/v2/everything?q=bitcoin OR ethereum&language=en&sortBy=publishedAt&pageSize=5&apiKey={API_KEY}"
    try:
        response = requests.get(url, timeout=15)
        if response.status_code == 429:
            msg_limit = "News API Rate Limit reached!"
            print(f"⚠️ {msg_limit}")
            send_telegram_alert(msg_limit)
            return []
        response.raise_for_status()
        return response.json().get("articles", [])
    except Exception as e:
        msg_err = f"API Error (News): {e}"
        print(f"⚠️ {msg_err}")
        send_telegram_alert(msg_err)
        return []

# 3. Main Loop Ingestion
print("🚀 Ingestion News Active: 15 Menit Interval...")
try:
    while True:
        news_list = fetch_crypto_news()
        if news_list:
            for article in news_list:
                payload = {
                    "metadata": {
                        "source": article.get("source", {}).get("name"),
                        "ingested_at": int(time.time())
                    },
                    "content": {
                        "title": article.get("title"),
                        "author": article.get("author"),
                        "description": article.get("description"),
                        "url": article.get("url"),
                        "published_at": article.get("publishedAt")
                    }
                }
                msg_key = article.get("title", "no-title")[:20]
                producer.produce(
                    topic=TOPIC_NAME,
                    key=msg_key,
                    value=json.dumps(payload),
                    callback=delivery_report
                )
            producer.flush()
        time.sleep(900)
except KeyboardInterrupt:
    print("\n🛑 Ingestion news dihentikan.")