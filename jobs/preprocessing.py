
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel

# ============================================================
# 1. KONFIGURASI SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("Fashion_Retail_Preprocessing")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

HDFS = "hdfs://namenode:8020/user/hadoop"

INPUT_PATH = f"{HDFS}/raw/transactions.csv"
OUTPUT_PATH = f"{HDFS}/clean/data_bersih"

# ============================================================
# 2. MEMBACA DATASET
# ============================================================

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(INPUT_PATH)
)

jumlah_awal = df.count()

print("\n" + "=" * 70)
print("PREPROCESSING GLOBAL FASHION RETAIL")
print("=" * 70)

print("Jumlah baris awal:", jumlah_awal)
print("Jumlah kolom awal:", len(df.columns))

# ============================================================
# 3. STANDARISASI NAMA KOLOM
# ============================================================

df = df.toDF(*[
    c.strip().replace(" ", "_")
    for c in df.columns
])

# Menghilangkan spasi pada nilai string
for c in df.columns:
    df = df.withColumn(c, F.trim(F.col(c)))

# ============================================================
# 4. KONVERSI TIPE DATA
# ============================================================

integer_columns = [
    "Line",
    "Customer_ID",
    "Product_ID",
    "Quantity",
    "Store_ID",
    "Employee_ID"
]

decimal_columns = [
    "Unit_Price",
    "Discount",
    "Line_Total",
    "Invoice_Total"
]

for c in integer_columns:
    df = df.withColumn(c, F.col(c).cast("int"))

for c in decimal_columns:
    df = df.withColumn(c, F.col(c).cast("decimal(18,4)"))

df = df.withColumn(
    "Date",
    F.to_timestamp("Date", "yyyy-MM-dd HH:mm:ss")
)

df = df.withColumn(
    "Currency",
    F.upper(F.col("Currency"))
)

df = df.withColumn(
    "Transaction_Type",
    F.initcap(F.col("Transaction_Type"))
)

df = df.persist(StorageLevel.MEMORY_AND_DISK)

# ============================================================
# 5. PEMERIKSAAN MISSING VALUE
# ============================================================

print("\n=== MISSING VALUE SEBELUM PEMBERSIHAN ===")

df.select([
    F.sum(
        F.when(
            F.col(c).isNull() |
            (F.trim(F.col(c).cast("string")) == ""),
            1
        ).otherwise(0)
    ).alias(c)
    for c in df.columns
]).show(vertical=True, truncate=False)

# ============================================================
# 6. PENANGANAN DUPLIKASI
# ============================================================

df_unique = df.dropDuplicates().persist(
    StorageLevel.MEMORY_AND_DISK
)

jumlah_unik = df_unique.count()

jumlah_duplikat = jumlah_awal - jumlah_unik

print("\n=== PEMERIKSAAN DUPLIKASI ===")
print("Duplikasi identik:", jumlah_duplikat)

df.unpersist()

# Periksa kombinasi Invoice ID dan Line
# yang masih berulang setelah duplikasi identik dihapus

conflict_keys = (
    df_unique
    .groupBy("Invoice_ID", "Line")
    .count()
    .filter(F.col("count") > 1)
    .select("Invoice_ID", "Line")
)

jumlah_kunci_konflik = conflict_keys.count()

print("Kunci Invoice ID + Line konflik:",
      jumlah_kunci_konflik)

# Jangan menghapus konflik secara sembarangan

if jumlah_kunci_konflik > 0:
    conflict_keys.show(10, truncate=False)

# ============================================================
# 7. PENANGANAN MISSING VALUE
# ============================================================

for c in ["Size", "Color"]:
    df_unique = df_unique.withColumn(
        c,
        F.when(
            F.col(c).isNull() |
            (F.col(c) == ""),
            F.lit("Unknown")
        ).otherwise(F.col(c))
    )

required_columns = [
    "Invoice_ID",
    "Line",
    "Customer_ID",
    "Product_ID",
    "Unit_Price",
    "Quantity",
    "Date",
    "Discount",
    "Line_Total",
    "Store_ID",
    "Employee_ID",
    "Currency",
    "Currency_Symbol",
    "SKU",
    "Transaction_Type",
    "Payment_Method",
    "Invoice_Total"
]

valid_required = F.lit(True)

for c in required_columns:
    valid_required = (
        valid_required &
        F.col(c).isNotNull() &
        (F.trim(F.col(c).cast("string")) != "")
    )

df_nonnull = df_unique.filter(valid_required)

jumlah_nonnull = df_nonnull.count()

jumlah_missing_dihapus = jumlah_unik - jumlah_nonnull

# ============================================================
# 8. VALIDASI DATA TIDAK WAJAR
# ============================================================

valid_basic = (
    (F.col("Line") > 0) &
    (F.col("Customer_ID") > 0) &
    (F.col("Product_ID") > 0) &
    (F.col("Store_ID") > 0) &
    (F.col("Employee_ID") > 0) &
    (F.col("Unit_Price") > 0) &
    (F.col("Quantity") > 0) &
    (F.col("Discount") >= 0) &
    (F.col("Discount") <= 1) &
    (F.col("Currency").isin(
        "USD", "EUR", "CNY", "GBP"
    )) &
    (F.col("Transaction_Type").isin(
        "Sale", "Return"
    ))
)

expected_sale = (
    F.col("Unit_Price") *
    F.col("Quantity") *
    (1 - F.col("Discount"))
)

valid_sale = (
    (F.col("Transaction_Type") == "Sale") &
    (F.col("Line_Total") > 0) &
    (F.col("Invoice_Total") > 0) &
    (
        F.abs(
            F.col("Line_Total") - expected_sale
        ) <= 0.01
    )
)

valid_return = (
    (F.col("Transaction_Type") == "Return") &
    (F.col("Line_Total") < 0) &
    (F.col("Invoice_Total") < 0) &
    (
        F.abs(F.col("Line_Total")) <=
        (
            F.col("Unit_Price") *
            F.col("Quantity") + 0.01
        )
    )
)

df_clean = df_nonnull.filter(
    valid_basic & (valid_sale | valid_return)
)

# ============================================================
# 9. FEATURE ENGINEERING WAKTU
# ============================================================

df_clean = (
    df_clean
    .withColumn("Year", F.year("Date"))
    .withColumn("Month", F.month("Date"))
    .withColumn(
        "Year_Month",
        F.date_format("Date", "yyyy-MM")
    )
    .withColumn(
        "Transaction_Date",
        F.to_date("Date")
    )
    .withColumn(
        "Day_of_Week",
        F.date_format("Date", "EEEE")
    )
)

df_clean = df_clean.persist(
    StorageLevel.MEMORY_AND_DISK
)

jumlah_akhir = df_clean.count()

jumlah_invalid = jumlah_nonnull - jumlah_akhir

jumlah_dihapus = jumlah_awal - jumlah_akhir

# ============================================================
# 10. RINGKASAN PREPROCESSING
# ============================================================

print("\n" + "=" * 70)
print("HASIL PREPROCESSING")
print("=" * 70)

print("Jumlah baris awal          :", jumlah_awal)
print("Duplikasi dihapus          :", jumlah_duplikat)
print("Missing utama dihapus      :", jumlah_missing_dihapus)
print("Data tidak valid dihapus   :", jumlah_invalid)
print("Total baris dihapus        :", jumlah_dihapus)
print("Jumlah baris akhir         :", jumlah_akhir)
print("Jumlah kolom akhir         :", len(df_clean.columns))
print("Kunci transaksi konflik    :", jumlah_kunci_konflik)

print(
    "Persentase data dipertahankan:",
    round(jumlah_akhir / jumlah_awal * 100, 4),
    "%"
)

print("\n=== MISSING VALUE SETELAH PEMBERSIHAN ===")

df_clean.select([
    F.sum(
        F.when(
            F.col(c).isNull() |
            (F.trim(F.col(c).cast("string")) == ""),
            1
        ).otherwise(0)
    ).alias(c)
    for c in df_clean.columns
]).show(vertical=True, truncate=False)

print("\n=== DISTRIBUSI JENIS TRANSAKSI ===")

df_clean.groupBy("Transaction_Type").count().show()

print("\n=== DISTRIBUSI MATA UANG ===")

df_clean.groupBy("Currency").count().show()

print("\n=== STRUKTUR DATA BERSIH ===")

df_clean.printSchema()

# ============================================================
# 11. PENYIMPANAN PARQUET
# ============================================================

df_clean.write.mode("overwrite").parquet(OUTPUT_PATH)

print("\n" + "=" * 70)
print("PREPROCESSING BERHASIL")
print("Output:", OUTPUT_PATH)
print("=" * 70)

df_clean.unpersist()

spark.stop()
