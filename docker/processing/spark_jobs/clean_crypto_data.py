from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_unixtime, from_utc_timestamp
from pyspark.sql.types import DoubleType

# IP hasil inspect minio_storage
MINIO_IP = "172.18.0.4"

# 1. Inisialisasi Spark Session
spark = SparkSession.builder \
    .appName("CryptoBronzeToSilver") \
    .config("spark.hadoop.fs.s3a.endpoint", f"{MINIO_IP}:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "admin") \
    .config("spark.hadoop.fs.s3a.secret.key", "password123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
    .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1") \
    .getOrCreate()

# 2. Konfigurasi Hadoop Runtime
hadoop_conf = spark._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.endpoint", f"{MINIO_IP}:9000")
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
hadoop_conf.set("fs.s3a.change.detection.mode", "none")

print(f"🚀 Spark Session Started. Mencari data di MinIO ({MINIO_IP})...")

try:
    # 3. Membaca Data Mentah (Bronze Layer)
    raw_df = spark.read.parquet("s3a://crypto-data-lake/raw/crypto_prices/*/*/*/*.parquet")
    
    # 4. Transformasi ke Silver Layer
    cleaned_df = raw_df.select(
        col("coin_id").alias("ticker"),
        col("price_usd").cast(DoubleType()).alias("price_usd"),
        col("change_24h").cast(DoubleType()).alias("change_24h"),
        from_utc_timestamp(from_unixtime(col("ingested_at")), "Asia/Jakarta").alias("waktu_wib")
    ).distinct()

    # Tampilkan preview di terminal
    print("\n✨ PREVIEW DATA SILVER LAYER (WIB):")
    cleaned_df.orderBy(col("price_usd").desc()).show(10, truncate=False)

    # 5. MENYIMPAN HASIL KE SILVER LAYER (MinIO)
    # Kita simpan dalam format Parquet agar efisien untuk proses join nanti
    print("💾 Menyimpan data ke Silver Layer di MinIO...")
    cleaned_df.write \
        .mode("overwrite") \
        .parquet("s3a://crypto-data-lake/silver/crypto_prices/")
    
    print("✅ Berhasil disimpan ke: silver/crypto_prices/")

except Exception as e:
    print(f"\n❌ Terjadi kesalahan: {e}")

finally:
    spark.stop()
    print("\n🛑 Spark Session Finished.")