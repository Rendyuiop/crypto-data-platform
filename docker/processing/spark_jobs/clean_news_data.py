from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_unixtime, from_utc_timestamp, lower, trim, length

# IP hasil inspect minio_storage
MINIO_IP = "172.18.0.4"

# 1. Inisialisasi Spark Session
spark = SparkSession.builder \
    .appName("NewsBronzeToSilver") \
    .config("spark.hadoop.fs.s3a.endpoint", f"{MINIO_IP}:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "admin") \
    .config("spark.hadoop.fs.s3a.secret.key", "password123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
    .getOrCreate()

# 2. Konfigurasi Hadoop Runtime
hadoop_conf = spark._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.endpoint", f"{MINIO_IP}:9000")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
hadoop_conf.set("fs.s3a.change.detection.mode", "none")

print(f"🚀 Memproses data BERITA (Flat Schema) di MinIO...")

try:
    # 3. Membaca data mentah News
    raw_news_df = spark.read.parquet("s3a://crypto-data-lake/raw/news_articles/*/*/*/*.parquet")
    
    # 4. Transformasi ke Silver Layer (MENGGUNAKAN SKEMA FLAT)
    cleaned_news_df = raw_news_df.select(
        col("source_name").alias("news_source"),
        lower(trim(col("title"))).alias("clean_title"),
        col("url"),
        from_utc_timestamp(from_unixtime(col("ingested_at")), "Asia/Jakarta").alias("waktu_wib")
    )

    # 5. Deduplikasi (Judul + Sumber)
    cleaned_news_df = cleaned_news_df.dropDuplicates(["clean_title", "news_source"])

    # 6. Filter Sampah
    cleaned_news_df = cleaned_news_df.filter(length(col("clean_title")) > 10)

    print("\n✨ PREVIEW BERITA BERSIH (WIB):")
    cleaned_news_df.orderBy(col("waktu_wib").desc()).show(10, truncate=60)

    # 7. Simpan ke Silver Layer di MinIO
    print("💾 Menyimpan data Berita ke Silver Layer...")
    cleaned_news_df.write \
        .mode("overwrite") \
        .parquet("s3a://crypto-data-lake/silver/news_articles/")
    
    print("✅ Berhasil disimpan ke: silver/news_articles/")

except Exception as e:
    print(f"\n❌ Terjadi kesalahan: {e}")

finally:
    spark.stop()
    print("\n🛑 Spark Session Finished.")