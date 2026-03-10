from pyspark.sql import SparkSession

# KEMBALI KE IP MENTAH (Sudah terbukti jalan di MacBook kamu)
M_IP = "172.18.0.4"
P_IP = "172.18.0.3" 

spark = SparkSession.builder \
    .appName("Final_Fix_Column_Rendy") \
    .config("spark.hadoop.fs.s3a.endpoint", f"{M_IP}:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "admin") \
    .config("spark.hadoop.fs.s3a.secret.key", "password123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider") \
    .getOrCreate()

h_conf = spark._jsc.hadoopConfiguration()
h_conf.set("fs.s3a.endpoint", f"{M_IP}:9000")
h_conf.set("fs.s3a.connection.ssl.enabled", "false")

print(f"\n🚀 START MIGRATION: {M_IP} -> {P_IP}")

try:
    print("📥 Reading from MinIO...")
    df_c = spark.read.parquet("s3a://crypto-data-lake/silver/crypto_prices/")
    df_r = spark.read.parquet("s3a://crypto-data-lake/silver/exchange_rates/")
    df_n = spark.read.parquet("s3a://crypto-data-lake/silver/news_articles/")

    print("🧹 Cleaning Duplicates...")
    df_c_clean = df_c.dropDuplicates(["ticker", "waktu_wib"])
    df_r_clean = df_r.dropDuplicates(["to_currency", "waktu_wib"])
    
    # PERBAIKAN DI SINI: Pakai 'clean_title' sesuai skema data kamu
    df_n_clean = df_n.dropDuplicates(["clean_title", "waktu_wib"])

    def send_to_db(df, t_name):
        print(f"📤 Sending to Table: {t_name}")
        u = f"jdbc:postgresql://{P_IP}:5432/crypto_warehouse"
        df.write.format("jdbc") \
          .option("url", u) \
          .option("dbtable", t_name) \
          .option("user", "rendy") \
          .option("password", "password123") \
          .option("driver", "org.postgresql.Driver") \
          .mode("overwrite").save() 

    send_to_db(df_c_clean, "silver_crypto_prices")
    send_to_db(df_r_clean, "silver_exchange_rates")
    send_to_db(df_n_clean, "silver_news_articles")

    print("\n✅ MIGRATION SUCCESSFUL!")

except Exception as e:
    print(f"\n❌ ERROR: {e}")

finally:
    spark.stop()