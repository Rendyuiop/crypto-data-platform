from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_unixtime, from_utc_timestamp, expr
from pyspark.sql.types import DoubleType

# IP hasil inspect minio_storage
MINIO_IP = "172.18.0.4"

# 1. Inisialisasi Spark Session
spark = SparkSession.builder \
    .appName("ExchangeRateBronzeToSilver") \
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

print(f"🚀 Memproses data KURS (Multi-Currency) di MinIO...")

try:
    # 3. Membaca data mentah Kurs
    # Pastikan nama folder 'exchange_rates' (dengan s) sesuai temuan tadi
    raw_ex_df = spark.read.parquet("s3a://crypto-data-lake/raw/exchange_rates/*/*/*/*.parquet")
    
    # 4. Transformasi ke Silver Layer (Unpivot menggunakan STACK)
    # Kita ubah kolom horizontal [idr, eur, sgd] menjadi baris vertikal
    # 'stack(3, ...)' artinya kita menumpuk 3 kolom
    cleaned_ex_df = raw_ex_df.select(
        col("base").alias("from_currency"),
        expr("stack(3, 'IDR', idr, 'EUR', eur, 'SGD', sgd)").alias("to_currency", "rate"),
        from_utc_timestamp(from_unixtime(col("ingested_at")), "Asia/Jakarta").alias("waktu_wib")
    ).distinct()

    # Memastikan tipe data rate adalah Double agar bisa dihitung nantinya
    cleaned_ex_df = cleaned_ex_df.withColumn("rate", col("rate").cast(DoubleType()))

    print("\n✨ PREVIEW DATA KURS MULTI-CURRENCY (WIB):")
    cleaned_ex_df.orderBy(col("waktu_wib").desc(), col("to_currency")).show(15, truncate=False)

    # 5. Simpan ke Silver Layer di MinIO
    print("💾 Menyimpan data Kurs ke Silver Layer...")
    cleaned_ex_df.write \
        .mode("overwrite") \
        .parquet("s3a://crypto-data-lake/silver/exchange_rates/")
    
    print("✅ Berhasil menyimpan semua mata uang ke: silver/exchange_rates/")

except Exception as e:
    print(f"\n❌ Terjadi kesalahan: {e}")

finally:
    spark.stop()
    print("\n🛑 Spark Session Finished.")