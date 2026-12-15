
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark import StorageLevel

# ============================================================
# 1. KONFIGURASI SPARK
# ============================================================

spark = (
    SparkSession.builder
    .appName("Fashion_Retail_Business_Analytics")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

HDFS = "hdfs://namenode:8020/user/hadoop"

INPUT_PATH = f"{HDFS}/clean/data_bersih"
OUTPUT_PATH = f"{HDFS}/output"
EXPORT_PATH = f"{HDFS}/export"

# ============================================================
# 2. MEMBACA DATA BERSIH
# ============================================================

df = spark.read.parquet(INPUT_PATH)

# Mengurangi tekanan memori executor
df = df.persist(StorageLevel.DISK_ONLY)

jumlah_data = df.count()

print("\n" + "=" * 70)
print("ANALISIS GLOBAL FASHION RETAIL")
print("=" * 70)

print("Jumlah baris data bersih:", jumlah_data)
print("Jumlah kolom:", len(df.columns))

# Pemeriksaan kunci transaksi
# Konflik retur dipertahankan karena bukan
# duplikasi identik yang terkonfirmasi.

konflik = (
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
)

print("\n=== PEMERIKSAAN KUNCI TRANSAKSI ===")

hasil_konflik = konflik.collect()

if hasil_konflik:
    for row in hasil_konflik:
        print(
            row["Transaction_Type"],
            "| Kunci konflik:",
            row["Jumlah_Kunci_Konflik"],
            "| Baris terlibat:",
            row["Jumlah_Baris_Terlibat"]
        )

    print(
        "Catatan: pengulangan identitas retur "
        "dipertahankan karena belum terbukti "
        "sebagai duplikasi yang tidak valid."
    )

else:
    print("Tidak terdapat konflik kunci transaksi.")

sale = F.col("Transaction_Type") == "Sale"
retur = F.col("Transaction_Type") == "Return"

# ============================================================
# 3. FUNGSI MENYIMPAN HASIL
# ============================================================

def simpan_hasil(data, nama):

    data = data.persist(StorageLevel.DISK_ONLY)

    # Penyimpanan hasil utama dalam Parquet
    data.write.mode("overwrite").parquet(
        f"{OUTPUT_PATH}/{nama}"
    )

    # Ekspor CSV untuk visualisasi
    (
        data.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(f"{EXPORT_PATH}/{nama}")
    )

    print(f"\nOutput berhasil: {nama}")

    data.unpersist()


# ============================================================
# 4. RINGKASAN PENJUALAN
# ============================================================

print("\n=== RINGKASAN PENJUALAN ===")

ringkasan = df.groupBy("Currency").agg(

    F.count("*").alias("Jumlah_Baris"),

    F.countDistinct(
        F.when(sale, F.col("Invoice_ID"))
    ).alias("Jumlah_Nota_Sale"),

    F.countDistinct(
        F.when(retur, F.col("Invoice_ID"))
    ).alias("Jumlah_ID_Return_Unik"),

    F.sum(
        F.when(sale, 1).otherwise(0)
    ).alias("Jumlah_Baris_Sale"),

    F.sum(
        F.when(retur, 1).otherwise(0)
    ).alias("Jumlah_Baris_Return"),

    F.sum(
        F.when(
            sale, F.col("Quantity")
        ).otherwise(0)
    ).alias("Unit_Terjual"),

    F.sum(
        F.when(
            retur, F.col("Quantity")
        ).otherwise(0)
    ).alias("Unit_Retur"),

    F.round(
        F.sum(
            F.when(
                sale, F.col("Line_Total")
            ).otherwise(0)
        ), 2
    ).alias("Nilai_Penjualan"),

    F.round(
        F.sum(
            F.when(
                retur, F.abs(F.col("Line_Total"))
            ).otherwise(0)
        ), 2
    ).alias("Nilai_Retur"),

    F.round(
        F.sum("Line_Total"), 2
    ).alias("Penjualan_Bersih")

).orderBy("Currency")

ringkasan = ringkasan.withColumn(
    "Rasio_Unit_Retur_Persen",
    F.when(
        F.col("Unit_Terjual") > 0,
        F.round(
            F.col("Unit_Retur") /
            F.col("Unit_Terjual") * 100,
            4
        )
    )
)

ringkasan.show(truncate=False)

simpan_hasil(
    ringkasan,
    "ringkasan_penjualan"
)

# ============================================================
# 5. BQ1 - ANALISIS PRODUK (SPARK SQL)
# ============================================================

print("\n=== BQ1: KONTRIBUSI PRODUK ===")

df.createOrReplaceTempView("fashion_retail")

bq1 = spark.sql("""
    WITH produk AS (

        SELECT
            Currency,
            Product_ID,

            COUNT(*) AS Jumlah_Baris_Item,

            COUNT(DISTINCT Invoice_ID)
                AS Jumlah_Nota,

            SUM(Quantity)
                AS Unit_Terjual,

            SUM(Line_Total)
                AS Nilai_Penjualan

        FROM fashion_retail

        WHERE Transaction_Type = 'Sale'

        GROUP BY Currency, Product_ID
    )

    SELECT

        Currency,
        Product_ID,
        Jumlah_Baris_Item,
        Jumlah_Nota,
        Unit_Terjual,

        ROUND(Nilai_Penjualan, 2)
            AS Nilai_Penjualan,

        ROUND(
            100.0 * Unit_Terjual /
            SUM(Unit_Terjual) OVER (
                PARTITION BY Currency
            ), 4
        ) AS Kontribusi_Unit_Persen,

        ROUND(
            100.0 * Nilai_Penjualan /
            SUM(Nilai_Penjualan) OVER (
                PARTITION BY Currency
            ), 4
        ) AS Kontribusi_Penjualan_Persen,

        DENSE_RANK() OVER (
            PARTITION BY Currency
            ORDER BY Nilai_Penjualan DESC
        ) AS Ranking_Penjualan

    FROM produk

    ORDER BY
        Currency,
        Ranking_Penjualan,
        Product_ID
""")

print("\n--- Lima Peringkat Produk Teratas ---")

bq1.filter(
    F.col("Ranking_Penjualan") <= 5
).show(30, truncate=False)

simpan_hasil(
    bq1,
    "bq1_produk"
)

# ============================================================
# 6. BQ2 - TREN PENJUALAN (SPARK DATAFRAME)
# ============================================================

print("\n=== BQ2: TREN PENJUALAN ===")

def agregasi_waktu(kolom_waktu):

    return df.groupBy(
        "Currency", kolom_waktu
    ).agg(

        F.countDistinct(
            F.when(sale, F.col("Invoice_ID"))
        ).alias("Jumlah_Nota_Sale"),

        F.sum(
            F.when(
                sale, F.col("Quantity")
            ).otherwise(0)
        ).alias("Unit_Terjual"),

        F.sum(
            F.when(
                retur, F.col("Quantity")
            ).otherwise(0)
        ).alias("Unit_Retur"),

        F.round(
            F.sum(
                F.when(
                    sale, F.col("Line_Total")
                ).otherwise(0)
            ), 2
        ).alias("Nilai_Penjualan"),

        F.round(
            F.sum(
                F.when(
                    retur, F.abs(F.col("Line_Total"))
                ).otherwise(0)
            ), 2
        ).alias("Nilai_Retur"),

        F.round(
            F.sum("Line_Total"), 2
        ).alias("Penjualan_Bersih")

    ).orderBy("Currency", kolom_waktu)


# ------------------------------------------------------------
# 6.1 TREN PENJUALAN HARIAN
# ------------------------------------------------------------

harian = agregasi_waktu(
    "Transaction_Date"
).persist(StorageLevel.DISK_ONLY)

print("\n--- Tren Harian ---")

harian.show(10, truncate=False)

simpan_hasil(
    harian,
    "bq2_tren_harian"
)


# ------------------------------------------------------------
# 6.2 TREN PENJUALAN BULANAN
# ------------------------------------------------------------

bulanan = agregasi_waktu("Year_Month")

# Menghitung cakupan hari pengamatan
# agar bulan yang belum lengkap dapat dibandingkan
# menggunakan rata-rata penjualan harian.

cakupan = df.agg(
    F.min("Transaction_Date").alias("Awal"),
    F.max("Transaction_Date").alias("Akhir")
)

bulanan = (
    bulanan
    .crossJoin(cakupan)

    .withColumn(
        "Awal_Bulan",
        F.to_date(
            F.concat(
                F.col("Year_Month"),
                F.lit("-01")
            )
        )
    )

    .withColumn(
        "Akhir_Bulan",
        F.last_day("Awal_Bulan")
    )

    .withColumn(
        "Hari_Pengamatan",
        F.datediff(
            F.least(
                "Akhir_Bulan", "Akhir"
            ),
            F.greatest(
                "Awal_Bulan", "Awal"
            )
        ) + 1
    )

    .withColumn(
        "Rata_Rata_Penjualan_Harian",
        F.round(
            F.col("Nilai_Penjualan") /
            F.col("Hari_Pengamatan"),
            2
        )
    )

    .drop(
        "Awal",
        "Akhir",
        "Awal_Bulan",
        "Akhir_Bulan"
    )

    .orderBy("Currency", "Year_Month")
)

bulanan = bulanan.persist(
    StorageLevel.DISK_ONLY
)

print("\n--- Tren Bulanan ---")

bulanan.show(10, truncate=False)

simpan_hasil(
    bulanan,
    "bq2_tren_bulanan"
)


# ------------------------------------------------------------
# 6.3 HARI PENJUALAN TERTINGGI
# ------------------------------------------------------------

window_harian = Window.partitionBy(
    "Currency"
).orderBy(
    F.desc("Nilai_Penjualan"),
    F.asc("Transaction_Date")
)

tertinggi_harian = (
    harian
    .withColumn(
        "Ranking",
        F.row_number().over(window_harian)
    )
    .filter(F.col("Ranking") == 1)
    .orderBy("Currency")
)

print("\n--- Hari Penjualan Tertinggi ---")

tertinggi_harian.show(truncate=False)

simpan_hasil(
    tertinggi_harian,
    "bq2_hari_tertinggi"
)


# ------------------------------------------------------------
# 6.4 BULAN PENJUALAN TERTINGGI
# ------------------------------------------------------------

window_bulanan = Window.partitionBy(
    "Currency"
).orderBy(
    F.desc("Rata_Rata_Penjualan_Harian"),
    F.asc("Year_Month")
)

tertinggi_bulanan = (
    bulanan
    .withColumn(
        "Ranking",
        F.row_number().over(window_bulanan)
    )
    .filter(F.col("Ranking") == 1)
    .orderBy("Currency")
)

print(
    "\n--- Bulan dengan Rata-Rata "
    "Penjualan Harian Tertinggi ---"
)

tertinggi_bulanan.show(truncate=False)

simpan_hasil(
    tertinggi_bulanan,
    "bq2_bulan_tertinggi"
)

harian.unpersist()
bulanan.unpersist()

# ============================================================
# 7. BQ3 - KINERJA TOKO DAN RETUR
# ============================================================

print("\n=== BQ3: KINERJA TOKO DAN RETUR ===")

bq3 = df.groupBy(
    "Currency", "Store_ID"
).agg(

    F.countDistinct(
        F.when(sale, F.col("Invoice_ID"))
    ).alias("Jumlah_Nota_Sale"),

    F.countDistinct(
        F.when(retur, F.col("Invoice_ID"))
    ).alias("Jumlah_ID_Return_Unik"),

    F.sum(
        F.when(sale, 1).otherwise(0)
    ).alias("Jumlah_Baris_Sale"),

    F.sum(
        F.when(retur, 1).otherwise(0)
    ).alias("Jumlah_Baris_Return"),

    F.sum(
        F.when(
            sale, F.col("Quantity")
        ).otherwise(0)
    ).alias("Unit_Terjual"),

    F.sum(
        F.when(
            retur, F.col("Quantity")
        ).otherwise(0)
    ).alias("Unit_Retur"),

    F.round(
        F.sum(
            F.when(
                sale, F.col("Line_Total")
            ).otherwise(0)
        ), 2
    ).alias("Nilai_Penjualan"),

    F.round(
        F.sum(
            F.when(
                retur, F.abs(F.col("Line_Total"))
            ).otherwise(0)
        ), 2
    ).alias("Nilai_Retur"),

    F.round(
        F.sum("Line_Total"), 2
    ).alias("Penjualan_Bersih")

)

# Menghitung rasio unit retur

bq3 = bq3.withColumn(

    "Rasio_Unit_Retur_Persen",

    F.when(
        F.col("Unit_Terjual") > 0,
        F.round(
            F.col("Unit_Retur") /
            F.col("Unit_Terjual") * 100,
            4
        )
    )
)

# Menghitung rasio nilai retur

bq3 = bq3.withColumn(

    "Rasio_Nilai_Retur_Persen",

    F.when(
        F.col("Nilai_Penjualan") > 0,
        F.round(
            F.col("Nilai_Retur") /
            F.col("Nilai_Penjualan") * 100,
            4
        )
    )
)

# Ranking toko berdasarkan penjualan bersih
# dalam kelompok mata uang yang sama.

window_toko = Window.partitionBy(
    "Currency"
).orderBy(
    F.desc("Penjualan_Bersih")
)

bq3 = (
    bq3
    .withColumn(
        "Ranking_Toko",
        F.dense_rank().over(window_toko)
    )
    .orderBy(
        "Currency",
        "Ranking_Toko"
    )
)

bq3.show(50, truncate=False)

simpan_hasil(
    bq3,
    "bq3_kinerja_toko"
)

# ============================================================
# 8. RINGKASAN OUTPUT
# ============================================================

print("\n" + "=" * 70)
print("SELURUH ANALISIS BISNIS BERHASIL")
print("=" * 70)

print("Jumlah data dianalisis:", jumlah_data)

print("\nOutput Parquet:", OUTPUT_PATH)
print("Output CSV:", EXPORT_PATH)

print("\nDaftar output:")

print("1. ringkasan_penjualan")
print("2. bq1_produk")
print("3. bq2_tren_harian")
print("4. bq2_tren_bulanan")
print("5. bq2_hari_tertinggi")
print("6. bq2_bulan_tertinggi")
print("7. bq3_kinerja_toko")

print("\nCatatan analisis:")

print(
    "- Nilai penjualan dipisahkan "
    "berdasarkan mata uang."
)

print(
    "- Nilai penjualan dihitung "
    "menggunakan Line_Total."
)

print(
    "- Pengulangan identitas retur "
    "dicatat sebagai keterbatasan dataset."
)

print(
    "- Rasio retur merupakan rasio agregat "
    "selama periode pengamatan."
)

df.unpersist()

spark.stop()
