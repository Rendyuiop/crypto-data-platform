from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime, timedelta
import requests

# --- KONFIGURASI TELEGRAM ---
def send_telegram_failure(context):
    """Fungsi yang dipanggil otomatis saat ada task yang FAILED"""
    token = "8571331821:AAHFGPPA85wDgLf53BUhj4l95NLqSLRd8js"
    chat_id = "1341833843"
    
    # Ambil info dari context Airflow
    task_id = context.get('task_instance').task_id
    dag_id = context.get('task_instance').dag_id
    execution_date = context.get('execution_date').strftime('%Y-%m-%d %H:%M:%S')
    log_url = context.get('task_instance').log_url
    
    # Format pesan Markdown
    text = (
        f"❌ *AIRFLOW PIPELINE FAILED* ❌\n\n"
        f"📌 *DAG:* `{dag_id}`\n"
        f"🛠️ *Task:* `{task_id}`\n"
        f"📅 *Waktu:* {execution_date}\n"
        f"🔗 [Lihat Log Airflow]({log_url})"
    )
    
    payload = {"chat_id": chat_id, "text": text, "parse_mode": "Markdown"}
    try:
        requests.post(f"https://api.telegram.org/bot{token}/sendMessage", json=payload, timeout=10)
    except Exception as e:
        print(f"Gagal kirim notif Telegram: {e}")

# --- DEFAULT ARGS ---
default_args = {
    'owner': 'rendy',
    'depends_on_past': False,
    'start_date': datetime(2026, 3, 9),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    # JURUS SAKTI: Pasang fungsi alert di sini
    'on_failure_callback': send_telegram_failure,
}

S3_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
POSTGRES_PACKAGES = "org.postgresql:postgresql:42.5.0"

with DAG(
    'crypto_processing_pipeline_v3', # Update versi biar fresh
    default_args=default_args,
    description='Pipeline Pemrosesan Data: Silver to Gold with Telegram Alert',
    schedule_interval='@hourly',
    catchup=False,
    tags=['production', 'spark', 'dbt', 'monitoring']
) as dag:

    # TAHAP 1: SPARK CLEANING
    with TaskGroup("spark_cleaning_jobs") as cleaners:
        
        clean_crypto = BashOperator(
            task_id='clean_crypto',
            bash_command=f"export DOCKER_API_VERSION=1.44 && docker exec spark_master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages {S3_PACKAGES} /opt/spark/jobs/spark_jobs/clean_crypto_data.py"
        )

        clean_exchange = BashOperator(
            task_id='clean_exchange',
            bash_command=f"export DOCKER_API_VERSION=1.44 && docker exec spark_master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages {S3_PACKAGES} /opt/spark/jobs/spark_jobs/clean_exchange_rate.py"
        )

        clean_news = BashOperator(
            task_id='clean_news',
            bash_command=f"export DOCKER_API_VERSION=1.44 && docker exec spark_master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages {S3_PACKAGES} /opt/spark/jobs/spark_jobs/clean_news_data.py"
        )

    # TAHAP 2: MIGRATION
    migration_to_postgres = BashOperator(
        task_id='spark_to_postgres',
        bash_command=f"export DOCKER_API_VERSION=1.44 && docker exec spark_master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages {S3_PACKAGES},{POSTGRES_PACKAGES} /opt/spark/jobs/spark_jobs/silver_to_postgres.py"
    )

    # TAHAP 3: DBT
    dbt_build_gold = BashOperator(
        task_id='dbt_run',
        bash_command='cd /opt/airflow/dbt/crypto_transformer && dbt run --profiles-dir .'
    )

    # ALUR KERJA
    cleaners >> migration_to_postgres >> dbt_build_gold