
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Fashion_Transaction_Key_Validation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(
    "hdfs://namenode:8020/user/hadoop/clean/data_bersih"
)

# Pemeriksaan kunci lama
print("\n=== KONFLIK KUNCI LAMA ===")

(
    df.groupBy(
        "Transaction_Type",
        "Invoice_ID",
        "Line"
    )
    .count()
    .filter(F.col("count") > 1)
    .groupBy("Transaction_Type")
    .agg(
        F.count("*").alias("Jumlah_Kunci_Konflik"),
        F.sum("count").alias("Jumlah_Baris_Terlibat")
    )
    .show(truncate=False)
)

# Pemeriksaan kandidat kunci baru
print("\n=== KONFLIK KUNCI BARU ===")

konflik_baru = (
    df.groupBy(
        "Invoice_ID",
        "Line",
        "Date"
    )
    .count()
    .filter(F.col("count") > 1)
)

jumlah_konflik = konflik_baru.count()

print("Jumlah konflik kunci baru:", jumlah_konflik)

if jumlah_konflik > 0:
    konflik_baru.show(10, truncate=False)

print("\n=== PEMERIKSAAN SELESAI ===")

spark.stop()
