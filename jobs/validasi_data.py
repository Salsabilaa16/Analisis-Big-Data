
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Fashion_Data_Validation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

path = "hdfs://namenode:8020/user/hadoop/raw/transactions.csv"

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(path)
)

print("\n=== STRUKTUR DATA ===")
df.printSchema()

print("\n=== STATISTIK BERDASARKAN JENIS TRANSAKSI ===")

df.groupBy("Transaction Type").agg(
    F.count("*").alias("Jumlah_Baris"),
    F.min("Quantity").alias("Min_Quantity"),
    F.max("Quantity").alias("Max_Quantity"),
    F.min("Unit Price").alias("Min_Price"),
    F.max("Unit Price").alias("Max_Price"),
    F.min("Discount").alias("Min_Discount"),
    F.max("Discount").alias("Max_Discount"),
    F.min("Line Total").alias("Min_Line_Total"),
    F.max("Line Total").alias("Max_Line_Total"),
    F.min("Invoice Total").alias("Min_Invoice_Total"),
    F.max("Invoice Total").alias("Max_Invoice_Total")
).show(truncate=False)

print("\n=== CONTOH TRANSAKSI RETURN ===")

df.filter(
    F.col("Transaction Type") == "Return"
).select(
    "Invoice ID",
    "Line",
    "Unit Price",
    "Quantity",
    "Discount",
    "Line Total",
    "Invoice Total",
    "Currency"
).show(10, truncate=False)

print("\n=== PEMERIKSAAN KONSISTENSI LINE TOTAL ===")

df.withColumn(
    "Selisih",
    F.abs(
        F.col("Line Total") -
        (
            F.col("Unit Price") *
            F.col("Quantity") *
            (1 - F.col("Discount"))
        )
    )
).groupBy("Transaction Type").agg(
    F.count("*").alias("Jumlah_Baris"),
    F.sum(
        F.when(F.col("Selisih") > 0.01, 1).otherwise(0)
    ).alias("Tidak_Konsisten"),
    F.max("Selisih").alias("Selisih_Maksimum")
).show(truncate=False)

print("\nVALIDASI SELESAI")

spark.stop()
