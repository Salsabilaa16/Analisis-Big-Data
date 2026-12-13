

\# Analisis Pola Penjualan dan Retur pada Sektor Ritel Fashion Menggunakan Hadoop dan Apache Spark



\## 1. Deskripsi Proyek



Proyek ini dikembangkan untuk memenuhi tugas Ujian Akhir Semester (UAS) mata kuliah Analisis Big Data, Program Studi S1 Sains Data, Fakultas Matematika dan Ilmu Pengetahuan Alam, Universitas Negeri Surabaya.



Proyek ini menerapkan teknologi Big Data untuk mengolah dan menganalisis dataset Global Fashion Retail Sales yang terdiri atas lebih dari enam juta baris item transaksi penjualan dan retur.



Apache Hadoop digunakan sebagai infrastruktur penyimpanan dan pemrosesan data terdistribusi melalui Hadoop Distributed File System (HDFS), YARN, dan MapReduce. Apache Spark digunakan untuk melakukan preprocessing, transformasi data, serta analisis bisnis menggunakan Spark SQL dan Spark DataFrame.



Hasil analisis disimpan dalam format Parquet dan CSV, kemudian divisualisasikan menggunakan Jupyter Notebook untuk menghasilkan informasi mengenai kontribusi produk, tren penjualan, kinerja toko, dan rasio retur.



Seluruh infrastruktur dijalankan menggunakan Docker Compose.



\## 2. Tujuan Proyek



1\. Mengimplementasikan klaster Hadoop dan Apache Spark menggunakan Docker Compose.

2\. Melakukan ingest dataset berukuran besar ke HDFS.

3\. Mengimplementasikan MapReduce pada dataset transaksi ritel fashion.

4\. Melakukan preprocessing dan pembersihan data menggunakan Apache Spark.

5\. Menganalisis pola penjualan dan retur menggunakan Spark SQL dan Spark DataFrame.

6\. Menyimpan hasil pemrosesan menggunakan format Parquet.

7\. Menghasilkan visualisasi dan wawasan bisnis berdasarkan hasil analisis.



\## 3. Pertanyaan Bisnis



\### Business Question 1 — Kontribusi Produk



Bagaimana kontribusi setiap produk terhadap volume dan nilai penjualan ritel fashion berdasarkan mata uang transaksi?



Metode: Spark SQL.



Indikator analisis:



\- Jumlah baris item penjualan.

\- Jumlah nota penjualan.

\- Jumlah unit terjual.

\- Nilai penjualan produk.

\- Persentase kontribusi volume penjualan.

\- Persentase kontribusi nilai penjualan.

\- Peringkat produk berdasarkan nilai penjualan.



\### Business Question 2 — Tren Penjualan



Bagaimana tren penjualan ritel fashion berdasarkan waktu, serta kapan periode penjualan tertinggi terjadi?



Metode: Spark DataFrame.



Indikator analisis:



\- Tren penjualan harian.

\- Tren penjualan bulanan.

\- Jumlah unit terjual.

\- Nilai penjualan dan retur.

\- Penjualan bersih.

\- Hari dengan nilai penjualan tertinggi.

\- Bulan dengan rata-rata penjualan harian tertinggi.



\### Business Question 3 — Kinerja Toko dan Retur



Bagaimana perbandingan kinerja penjualan dan tingkat retur antar toko ritel fashion?



Metode: Spark DataFrame.



Indikator analisis:



\- Jumlah nota penjualan.

\- Jumlah ID retur unik.

\- Jumlah unit terjual.

\- Jumlah unit retur.

\- Nilai penjualan.

\- Nilai retur.

\- Penjualan bersih.

\- Rasio unit retur.

\- Rasio nilai retur.

\- Peringkat toko berdasarkan penjualan bersih.



\## 4. Sumber dan Deskripsi Dataset



\### 4.1 Identitas Dataset



| Keterangan | Informasi |

|---|---|

| Nama dataset | Global Fashion Retail Sales |

| Platform | Kaggle |

| Kreator | Ric. G. (ricgomes) |

| File yang digunakan | transactions.csv |

| Format | CSV |

| Jenis data | Data transaksi ritel sintetis |

| Jumlah baris data | 6.416.827 |

| Jumlah kolom | 19 |

| Ukuran file | 805.152.362 bytes |

| Ukuran desimal | 805,15 MB |

| Ukuran berdasarkan HDFS | 767,9 MiB |

| Periode awal | 1 Januari 2023 |

| Periode akhir | 18 Maret 2025 |

| Jumlah toko | 35 |

| Mata uang | CNY, EUR, GBP, USD |

| Jenis transaksi | Sale dan Return |

| Lisensi | CC BY 4.0 |

| Tanggal pengunduhan | 11 Desember 2026 |



Sumber dataset:



https://www.kaggle.com/datasets/ricgomes/global-fashion-retail-sales



Lisensi:



https://creativecommons.org/licenses/by/4.0/



Dataset merupakan data sintetis yang dirancang untuk merepresentasikan aktivitas transaksi penjualan dan retur pada sektor ritel fashion.



Proyek ini menggunakan file transactions.csv secara langsung dari dataset sumber tanpa melakukan penggandaan data untuk memenuhi ketentuan ukuran Big Data.



\### 4.2 Lisensi dan Atribusi



Dataset menggunakan lisensi Creative Commons Attribution 4.0 International (CC BY 4.0).



Lisensi tersebut memperbolehkan penggunaan, penyalinan, distribusi, serta modifikasi dataset dengan tetap memberikan atribusi kepada kreator asli, menyertakan tautan lisensi, dan menjelaskan perubahan yang dilakukan.



Atribusi dataset:



Global Fashion Retail Sales oleh Ric. G. (ricgomes), diperoleh melalui Kaggle pada 11 Desember 2026, dengan lisensi Creative Commons Attribution 4.0 International.



Perubahan terhadap dataset dalam proyek ini meliputi:



\- Standarisasi nama kolom.

\- Konversi tipe data.

\- Penanganan missing value.

\- Penghapusan duplikasi identik.

\- Validasi data tidak wajar.

\- Penambahan atribut waktu.

\- Konversi data bersih menjadi Parquet.

\- Agregasi untuk analisis bisnis.



Lisensi tersebut berlaku pada dataset sumber dan tidak secara otomatis menetapkan lisensi untuk kode program proyek.



\### 4.3 Data Dictionary



| Kolom | Tipe Data | Deskripsi |

|---|---|---|

| Invoice ID | String | Identitas nota transaksi |

| Line | Integer | Nomor baris item dalam nota |

| Customer ID | Integer | Identitas pelanggan |

| Product ID | Integer | Identitas produk |

| Size | String | Ukuran produk |

| Color | String | Warna produk |

| Unit Price | Numerik | Harga satuan produk |

| Quantity | Integer | Jumlah unit produk |

| Date | Timestamp | Waktu transaksi |

| Discount | Numerik | Proporsi diskon |

| Line Total | Numerik | Nilai transaksi pada setiap baris item |

| Store ID | Integer | Identitas toko |

| Employee ID | Integer | Identitas pegawai |

| Currency | String | Kode mata uang transaksi |

| Currency Symbol | String | Simbol mata uang |

| SKU | String | Identitas Stock Keeping Unit |

| Transaction Type | String | Jenis transaksi Sale atau Return |

| Payment Method | String | Metode pembayaran |

| Invoice Total | Numerik | Total nilai dalam nota transaksi |



\### 4.4 Distribusi Data Awal



| Jenis Transaksi | Jumlah Baris |

|---|---:|

| Sale | 6.077.200 |

| Return | 339.627 |

| Total | 6.416.827 |



Satu baris data merepresentasikan satu catatan item transaksi, bukan satu nota transaksi secara keseluruhan.



\## 5. Teknologi yang Digunakan



| Teknologi | Fungsi |

|---|---|

| Docker | Menjalankan layanan dalam container |

| Docker Compose | Mengelola konfigurasi seluruh layanan |

| Apache Hadoop 3.4.2 | Infrastruktur pemrosesan Big Data |

| HDFS | Penyimpanan data terdistribusi |

| YARN | Pengelolaan sumber daya Hadoop |

| Hadoop MapReduce | Pemrosesan data secara batch |

| Apache Spark 3.5.9 | Preprocessing dan analisis Big Data |

| PySpark | Antarmuka Python untuk Apache Spark |

| Spark SQL | Analisis data menggunakan SQL |

| Spark DataFrame | Transformasi dan agregasi data |

| Apache Parquet | Penyimpanan data kolumnar |

| Python | Bahasa pemrograman |

| Pandas | Audit dan pembacaan hasil agregasi |

| Matplotlib | Visualisasi hasil analisis |

| Jupyter Notebook | Visualisasi dan interpretasi |

| GitHub | Dokumentasi dan penyimpanan kode proyek |



\## 6. Arsitektur Sistem



\### 6.1 Alur Pemrosesan Data



```mermaid

flowchart TD

&#x20;   A\[Kaggle Global Fashion Retail Sales] --> B\[transactions.csv]

&#x20;   B --> C\[Audit Dataset]

&#x20;   C --> D\[HDFS Raw Data]

&#x20;   D --> E\[Hadoop MapReduce]

&#x20;   D --> F\[Apache Spark Preprocessing]

&#x20;   E --> G\[HDFS MapReduce Output]

&#x20;   F --> H\[HDFS Clean Data Parquet]

&#x20;   H --> I\[Spark SQL BQ1]

&#x20;   H --> J\[Spark DataFrame BQ2]

&#x20;   H --> K\[Spark DataFrame BQ3]

&#x20;   I --> L\[HDFS Output Parquet]

&#x20;   J --> L

&#x20;   K --> L

&#x20;   L --> M\[Export CSV]

&#x20;   M --> N\[Jupyter Notebook]

&#x20;   N --> O\[Visualisasi dan Wawasan Bisnis]

```



\### 6.2 Komponen Klaster



| Container | Fungsi |

|---|---|

| namenode | Mengelola metadata HDFS |

| datanode | Menyimpan blok data HDFS |

| resourcemanager | Mengelola sumber daya YARN |

| nodemanager | Menjalankan dan mengawasi tugas YARN |

| spark-master | Mengelola aplikasi dan sumber daya Spark |

| spark-worker | Menjalankan pemrosesan Spark |



Klaster terdiri atas enam container yang berjalan dalam jaringan Docker Compose.



\### 6.3 Web Interface



| Layanan | Alamat |

|---|---|

| HDFS NameNode | http://localhost:9870 |

| YARN ResourceManager | http://localhost:8088 |

| Spark Master | http://localhost:8080 |

| Spark Worker | http://localhost:8081 |



Spark Master menggunakan alamat internal:



```text

spark://spark-master:7077

```



HDFS menggunakan alamat internal:



```text

hdfs://namenode:8020

```



\## 7. Struktur Folder Proyek



```text

UAS-ABD-Fashion-Retail/

│

├── docker-compose.yml

├── config

├── README.md

│

├── data/

│   ├── transactions.csv

│   ├── clean/

│   │   └── data\_bersih/

│   ├── output/

│   │   ├── mapreduce\_transaction/

│   │   ├── ringkasan\_penjualan/

│   │   ├── bq1\_produk/

│   │   ├── bq2\_tren\_harian/

│   │   ├── bq2\_tren\_bulanan/

│   │   ├── bq2\_hari\_tertinggi/

│   │   ├── bq2\_bulan\_tertinggi/

│   │   └── bq3\_kinerja\_toko/

│   └── export/

│       ├── ringkasan\_penjualan/

│       ├── bq1\_produk/

│       ├── bq2\_tren\_harian/

│       ├── bq2\_tren\_bulanan/

│       ├── bq2\_hari\_tertinggi/

│       ├── bq2\_bulan\_tertinggi/

│       └── bq3\_kinerja\_toko/

│

├── jobs/

│   ├── audit\_dataset.py

│   ├── mapper.awk

│   ├── reducer.awk

│   ├── validasi\_data.py

│   ├── preprocessing.py

│   ├── cek\_konflik.py

│   └── analisis\_batch.py

│

├── visualisasi/

│   └── visualisasi.ipynb

│

└── dokumentasi/

&#x20;   └── screenshot/

```



Struktur tersebut merupakan struktur kerja lokal setelah proses ingest, preprocessing, analisis, dan ekspor selesai.



File transaksi mentah dan cadangan Parquet berukuran besar tidak disertakan dalam repository GitHub. Dataset mentah dapat diperoleh melalui sumber Kaggle yang telah dicantumkan.



\## 8. Persiapan Lingkungan



\### 8.1 Prasyarat



Pastikan perangkat telah memiliki:



\- Docker Desktop.

\- Docker Compose.

\- Python 3.

\- Jupyter Notebook.

\- Pandas.

\- Matplotlib.



Pemeriksaan Docker:



```cmd

docker --version

docker compose version

```



Instalasi library Python apabila belum tersedia:



```cmd

pip install pandas matplotlib jupyter

```



\### 8.2 Persiapan Dataset



1\. Unduh dataset Global Fashion Retail Sales melalui Kaggle.

2\. Ekstrak dataset.

3\. Ambil file transactions.csv.

4\. Masukkan file tersebut ke folder data.



Lokasi dataset:



```text

data/transactions.csv

```



\### 8.3 Masuk ke Folder Proyek



Buka Command Prompt pada direktori proyek.



```cmd

cd C:\\Users\\User\\UAS-ABD-Fashion-Retail

```



Sesuaikan lokasi tersebut apabila proyek disimpan pada direktori yang berbeda.



\## 9. Audit Dataset



Audit dataset dilakukan menggunakan Python dan Pandas dengan pembacaan data secara bertahap menggunakan chunksize.



Jalankan:



```cmd

python jobs\\audit\_dataset.py

```



Audit dilakukan untuk mengetahui:



\- Jumlah baris dan kolom.

\- Ukuran dataset.

\- Missing value.

\- Distribusi jenis transaksi.

\- Distribusi mata uang.

\- Periode transaksi.



Hasil audit menunjukkan dataset memiliki 6.416.827 baris dan 19 kolom.



Missing value ditemukan pada dua atribut berikut:



| Kolom | Missing Value | Persentase |

|---|---:|---:|

| Size | 413.102 | 6,4378% |

| Color | 4.350.783 | 67,8027% |



Sebanyak 17 atribut lainnya tidak memiliki missing value berdasarkan audit awal.



\## 10. Menjalankan Klaster Docker



Jalankan seluruh layanan menggunakan satu perintah:



```cmd

docker compose up -d

```



Periksa status container:



```cmd

docker compose ps

```



Pastikan enam container berada dalam kondisi Up.



Verifikasi HDFS:



```cmd

docker compose exec namenode hdfs dfsadmin -report

```



Verifikasi YARN:



```cmd

docker compose exec resourcemanager yarn node -list

```



Verifikasi Spark melalui:



```text

http://localhost:8080

```



Pastikan Spark Worker terdaftar pada Spark Master.



\## 11. Ingest Dataset ke HDFS



\### 11.1 Membuat Direktori HDFS



```cmd

docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw

```



\### 11.2 Memasukkan Dataset



```cmd

docker compose exec namenode hdfs dfs -put /data/transactions.csv /user/hadoop/raw/

```



\### 11.3 Memeriksa Dataset



```cmd

docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw

```



Periksa jumlah baris:



```cmd

docker compose exec namenode bash -c "hdfs dfs -cat /user/hadoop/raw/transactions.csv | wc -l"

```



Hasil:



```text

6416828

```



Jumlah tersebut terdiri atas 6.416.827 baris data dan satu baris header.



Periksa bagian awal dataset:



```cmd

docker compose exec namenode hdfs dfs -head /user/hadoop/raw/transactions.csv

```



\## 12. Implementasi MapReduce



\### 12.1 Pengujian MapReduce Pi



Pengujian Pi digunakan untuk memeriksa kemampuan klaster Hadoop dalam menjalankan job MapReduce melalui YARN.



```cmd

docker compose exec resourcemanager yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.2.jar pi 10 15

```



\### 12.2 MapReduce pada Dataset Fashion Retail



MapReduce digunakan untuk menghitung jumlah baris berdasarkan jenis transaksi Sale dan Return.



File mapper:



```text

jobs/mapper.awk

```



File reducer:



```text

jobs/reducer.awk

```



Mapper menghasilkan pasangan key-value berupa jenis transaksi dan angka satu.



```text

Sale    1

Return  1

```



Reducer menjumlahkan seluruh nilai berdasarkan jenis transaksi.



Salin mapper dan reducer ke container ResourceManager:



```cmd

docker compose cp jobs/mapper.awk resourcemanager:/tmp/mapper.awk

```



```cmd

docker compose cp jobs/reducer.awk resourcemanager:/tmp/reducer.awk

```



Jalankan Hadoop Streaming:



```cmd

docker compose exec resourcemanager hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.2.jar -D mapreduce.job.name=Fashion\_Transaction\_Count -D mapreduce.job.reduces=1 -files /tmp/mapper.awk,/tmp/reducer.awk -mapper "awk -f mapper.awk" -reducer "awk -f reducer.awk" -input /user/hadoop/raw/transactions.csv -output /user/hadoop/output/mapreduce\_transaction

```



Tampilkan hasil MapReduce:



```cmd

docker compose exec namenode hdfs dfs -cat /user/hadoop/output/mapreduce\_transaction/part-00000

```



Hasil:



```text

Return  339627

Sale    6077200

```



Hasil MapReduce sesuai dengan hasil audit dataset menggunakan Pandas.



Apabila job MapReduce dijalankan ulang, gunakan direktori output baru atau hapus direktori output MapReduce sebelumnya setelah memastikan hasilnya telah dicadangkan.



\## 13. Validasi dan Preprocessing Apache Spark



\### 13.1 Validasi Data



Jalankan:



```cmd

docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 /opt/jobs/validasi\_data.py

```



Validasi dilakukan terhadap:



\- Struktur tipe data.

\- Minimum dan maksimum harga.

\- Minimum dan maksimum kuantitas.

\- Rentang diskon.

\- Nilai penjualan.

\- Nilai retur.

\- Konsistensi perhitungan Line Total.



Hasil validasi menunjukkan transaksi Sale mempunyai Line Total positif, sedangkan transaksi Return mempunyai Line Total negatif.



Kuantitas produk pada kedua jenis transaksi bernilai positif dengan rentang satu hingga tiga unit.



\### 13.2 Penanganan Missing Value



Missing value pada atribut Size dan Color diisi menggunakan kategori Unknown.



Penanganan tersebut dilakukan karena informasi ukuran dan warna tidak selalu tersedia atau relevan untuk seluruh jenis produk.



Baris dengan atribut utama yang tidak valid disaring berdasarkan aturan preprocessing.



\### 13.3 Penanganan Duplikasi



Duplikasi identik ditangani menggunakan fungsi dropDuplicates() pada Spark DataFrame.



Pemeriksaan tambahan dilakukan terhadap kombinasi Invoice\_ID dan Line.



Ditemukan:



\- 19.644 kombinasi Invoice\_ID dan Line berulang.

\- 41.158 baris terlibat dalam pengulangan identitas.

\- Seluruh konflik kunci lama berasal dari transaksi Return.

\- Penambahan atribut Date mengurangi konflik menjadi 2.947 kombinasi.



Pengulangan identitas retur yang bukan duplikasi identik dipertahankan karena terdapat perbedaan tanggal, produk, atau karakteristik transaksi lainnya.



Keputusan tersebut dicatat sebagai keterbatasan kualitas dataset.



Program pemeriksaan konflik:



```cmd

docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 /opt/jobs/cek\_konflik.py

```



Program tersebut digunakan untuk pemeriksaan tambahan setelah data bersih tersedia.



\### 13.4 Validasi Data Tidak Wajar



Aturan validasi meliputi:



\- Harga satuan lebih besar dari nol.

\- Kuantitas lebih besar dari nol.

\- Diskon berada pada rentang nol hingga satu.

\- Jenis transaksi berupa Sale atau Return.

\- Mata uang berupa CNY, EUR, GBP, atau USD.

\- Line Total dan Invoice Total penjualan bernilai positif.

\- Line Total dan Invoice Total retur bernilai negatif.



Untuk transaksi Sale:



Line Total = Unit Price × Quantity × (1 - Discount)



Validasi menggunakan toleransi pembulatan sebesar 0,01.



Untuk transaksi Return, validasi dilakukan berdasarkan tanda negatif dan batas nominal pengembalian, bukan menggunakan rumus penjualan secara langsung.



\### 13.5 Feature Engineering



Lima atribut waktu ditambahkan untuk mendukung analisis temporal.



| Atribut | Deskripsi |

|---|---|

| Year | Tahun transaksi |

| Month | Bulan transaksi |

| Year\_Month | Kombinasi tahun dan bulan |

| Transaction\_Date | Tanggal transaksi |

| Day\_of\_Week | Nama hari transaksi |



\### 13.6 Menjalankan Preprocessing



```cmd

docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 /opt/jobs/preprocessing.py

```



Output disimpan dalam format Parquet pada:



```text

/user/hadoop/clean/data\_bersih

```



\### 13.7 Hasil Preprocessing



| Indikator | Sebelum | Sesudah |

|---|---:|---:|

| Jumlah baris | 6.416.827 | 6.416.029 |

| Jumlah kolom | 19 | 24 |

| Format | CSV | Parquet |

| Ukuran logis data | 767,9 MiB | 270,1 MiB |



Sebanyak 798 baris berkurang setelah preprocessing.



Persentase data yang dipertahankan sebesar 99,9876%.



Pengurangan ukuran logis data setelah konversi menjadi Parquet sebesar 64,83%.



Penurunan ukuran penyimpanan terutama berkaitan dengan perubahan format penyimpanan kolumnar dan kompresi Parquet, bukan hanya pengurangan jumlah baris.



\### 13.8 Pemeriksaan Output Parquet



```cmd

docker compose exec namenode hdfs dfs -ls -h /user/hadoop/clean/data\_bersih

```



Perbandingan ukuran data:



```cmd

docker compose exec namenode hdfs dfs -du -s -h /user/hadoop/raw

```



```cmd

docker compose exec namenode hdfs dfs -du -s -h /user/hadoop/clean/data\_bersih

```



\## 14. Analisis Bisnis Menggunakan Apache Spark



Analisis dilakukan menggunakan data bersih berformat Parquet.



Program utama:



```text

jobs/analisis\_batch.py

```



Jalankan:



```cmd

docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g --total-executor-cores 2 /opt/jobs/analisis\_batch.py

```



\### 14.1 Aturan Perhitungan



| Indikator | Perhitungan |

|---|---|

| Jumlah nota penjualan | COUNT DISTINCT Invoice\_ID pada Sale |

| Jumlah ID retur unik | COUNT DISTINCT Invoice\_ID pada Return |

| Unit terjual | SUM Quantity pada Sale |

| Unit retur | SUM Quantity pada Return |

| Nilai penjualan | SUM Line\_Total pada Sale |

| Nilai retur | SUM nilai absolut Line\_Total pada Return |

| Penjualan bersih | Nilai penjualan dikurangi nilai retur |

| Rasio unit retur | Unit retur / Unit terjual × 100% |

| Rasio nilai retur | Nilai retur / Nilai penjualan × 100% |



Nilai penjualan dihitung menggunakan Line\_Total karena Invoice\_Total dapat muncul berulang pada beberapa baris item dalam satu nota.



Seluruh agregasi nominal penjualan dipisahkan berdasarkan mata uang transaksi. Nilai dalam mata uang yang berbeda tidak dijumlahkan secara langsung.



\### 14.2 Analisis BQ1



Analisis kontribusi produk menggunakan Spark SQL melalui temporary view.



Pemrosesan mencakup:



\- SELECT.

\- WHERE.

\- GROUP BY.

\- COUNT DISTINCT.

\- SUM.

\- Window function.

\- DENSE\_RANK.



Agregasi dilakukan berdasarkan Currency dan Product\_ID.



Output:



```text

/user/hadoop/output/bq1\_produk

```



\### 14.3 Analisis BQ2



Analisis tren penjualan menggunakan Spark DataFrame dengan pengelompokan berdasarkan tanggal dan bulan.



Pemrosesan mencakup:



\- GroupBy.

\- Aggregation.

\- Date transformation.

\- Window function.

\- Ranking.



Bulan dengan cakupan pengamatan tidak lengkap dibandingkan menggunakan rata-rata penjualan harian agar total bulanan tidak dibandingkan secara langsung tanpa memperhatikan jumlah hari.



Output:



```text

/user/hadoop/output/bq2\_tren\_harian

/user/hadoop/output/bq2\_tren\_bulanan

/user/hadoop/output/bq2\_hari\_tertinggi

/user/hadoop/output/bq2\_bulan\_tertinggi

```



\### 14.4 Analisis BQ3



Analisis kinerja toko menggunakan Spark DataFrame berdasarkan Currency dan Store\_ID.



Kinerja toko diukur melalui penjualan bersih, volume penjualan, dan rasio retur.



Peringkat toko dihitung berdasarkan penjualan bersih dalam kelompok mata uang yang sama.



Output:



```text

/user/hadoop/output/bq3\_kinerja\_toko

```



\## 15. Penyimpanan Hasil Analisis



Hasil pemrosesan utama disimpan dalam format Parquet pada HDFS.



Selain itu, hasil agregasi diekspor dalam format CSV untuk keperluan visualisasi.



| Nama Output | Deskripsi |

|---|---|

| ringkasan\_penjualan | Ringkasan penjualan per mata uang |

| bq1\_produk | Kontribusi dan peringkat produk |

| bq2\_tren\_harian | Tren penjualan harian |

| bq2\_tren\_bulanan | Tren penjualan bulanan |

| bq2\_hari\_tertinggi | Hari penjualan tertinggi |

| bq2\_bulan\_tertinggi | Bulan dengan rata-rata harian tertinggi |

| bq3\_kinerja\_toko | Kinerja toko dan rasio retur |



Pemeriksaan output Parquet:



```cmd

docker compose exec namenode hdfs dfs -ls -R /user/hadoop/output

```



Pemeriksaan hasil ekspor:



```cmd

docker compose exec namenode hdfs dfs -ls /user/hadoop/export

```



\## 16. Ekspor Hasil ke Penyimpanan Lokal



Salin hasil CSV dari HDFS ke folder lokal:



```cmd

docker compose exec namenode hdfs dfs -get /user/hadoop/export /data/

```



Cadangkan data bersih:



```cmd

docker compose exec namenode hdfs dfs -get /user/hadoop/clean /data/

```



Cadangkan hasil MapReduce dan Spark:



```cmd

docker compose exec namenode hdfs dfs -get /user/hadoop/output /data/

```



Periksa struktur folder:



```cmd

tree data /f

```



Hasil ekspor CSV tersedia pada:



```text

data/export/

```



Apabila direktori tujuan sudah tersedia, tidak perlu menjalankan perintah ekspor kembali kecuali ingin memperbarui cadangan hasil analisis.



\## 17. Visualisasi Menggunakan Jupyter Notebook



Notebook visualisasi:



```text

visualisasi/visualisasi.ipynb

```



Jalankan Jupyter Notebook dari direktori utama proyek:



```cmd

jupyter notebook

```



Buka folder visualisasi dan pilih file visualisasi.ipynb.



Jalankan seluruh cell menggunakan fitur Run All Cells.



Notebook menggunakan hasil agregasi CSV dari folder data/export.



Visualisasi yang dihasilkan:



1\. Sepuluh produk dengan nilai penjualan tertinggi.

2\. Sepuluh produk dengan volume penjualan tertinggi.

3\. Tren nilai penjualan bulanan.

4\. Rata-rata penjualan harian per bulan.

5\. Penjualan bersih antar toko.

6\. Rasio unit retur antar toko.



Seluruh grafik ditampilkan langsung di dalam notebook tanpa menyimpan file gambar secara terpisah.



Simpan notebook setelah seluruh cell berhasil dijalankan agar output visualisasi dapat dilihat kembali.



\## 18. Ringkasan Hasil Analisis



\### 18.1 Kontribusi Produk



Analisis BQ1 menunjukkan bahwa kontribusi nilai dan volume penjualan dapat berbeda antar produk.



Produk dengan nilai penjualan tertinggi tidak selalu merupakan produk dengan volume penjualan tertinggi karena terdapat perbedaan harga dan diskon.



Hasil pemeringkatan produk dapat digunakan sebagai dasar simulasi evaluasi portofolio produk dan perencanaan persediaan.



\### 18.2 Tren Penjualan



Analisis BQ2 menunjukkan adanya variasi penjualan berdasarkan waktu.



Peningkatan aktivitas penjualan pada bulan Desember terlihat dalam hasil analisis dataset sintetis.



Informasi mengenai periode penjualan tertinggi dapat digunakan sebagai dasar simulasi perencanaan persediaan, promosi, dan kesiapan operasional toko.



\### 18.3 Kinerja Toko dan Retur



Analisis BQ3 mencakup 35 toko dalam empat kelompok mata uang.



Rasio retur dihitung berdasarkan perbandingan jumlah unit retur terhadap jumlah unit terjual selama periode pengamatan.



Perbandingan tersebut dapat digunakan untuk mengidentifikasi toko yang memerlukan evaluasi lebih lanjut terhadap aktivitas pengembalian produk.



Perbandingan nominal penjualan antar toko dilakukan dalam kelompok mata uang yang sama.



Hasil numerik terperinci, tabel, grafik, dan interpretasi tersedia dalam notebook visualisasi.



\## 19. Kendala dan Solusi



| Kendala | Solusi |

|---|---|

| Dataset berukuran besar | Audit menggunakan pembacaan data bertahap dan pemrosesan Spark |

| Missing value pada Size dan Color | Menggunakan kategori Unknown |

| Line Total retur bernilai negatif | Menerapkan aturan validasi terpisah antara Sale dan Return |

| Pengulangan identitas retur | Memeriksa konflik dan mempertahankan baris yang belum terbukti sebagai duplikasi |

| Analisis terhenti karena asumsi kunci unik | Mengubah validasi konflik menjadi pemberitahuan tanpa menghentikan analisis |

| Executor Spark sempat berhenti | Menggunakan DISK\_ONLY pada penyimpanan cache analisis |

| Mata uang transaksi berbeda | Melakukan agregasi berdasarkan Currency |

| Invoice Total berulang | Menggunakan Line\_Total dalam agregasi nilai penjualan |

| Periode bulan tidak lengkap | Menggunakan rata-rata penjualan harian |

| Ukuran penyimpanan CSV relatif besar | Menggunakan format Parquet |



\## 20. Keterbatasan Proyek



1\. Dataset merupakan data sintetis sehingga hasil analisis tidak dapat langsung digeneralisasikan sebagai kondisi perusahaan ritel nyata.

2\. Analisis menggunakan file transaksi tanpa penggabungan tabel produk, pelanggan, pegawai, atau toko.

3\. Produk dan toko diidentifikasi menggunakan Product\_ID dan Store\_ID.

4\. Perbedaan mata uang tidak dikonversi karena tidak tersedia data nilai tukar yang digunakan dalam proyek.

5\. Pengulangan identitas retur yang tidak dapat dipastikan statusnya berpotensi memengaruhi estimasi volume dan nilai retur.

6\. Rasio unit retur merupakan rasio agregat, bukan probabilitas pengembalian suatu barang yang telah terjual.

7\. Periode Maret 2025 tidak mencakup satu bulan penuh.

8\. Klaster dijalankan pada lingkungan lokal menggunakan satu DataNode dan satu Spark Worker sehingga belum merepresentasikan infrastruktur produksi berskala besar.

9\. Proses ingest, preprocessing, analisis, dan visualisasi dijalankan secara bertahap melalui perintah manual.



\## 21. Menghentikan Klaster



Untuk menghentikan layanan tanpa menghapus container:



```cmd

docker compose stop

```



Untuk menjalankan kembali container:



```cmd

docker compose start

```



Periksa kembali layanan setelah dijalankan:



```cmd

docker compose ps

```



Hindari menjalankan docker compose down sebelum seluruh hasil pemrosesan dicadangkan.



Konfigurasi proyek tidak menggunakan persistent volume khusus untuk penyimpanan internal HDFS. Penghapusan container dapat menyebabkan hilangnya data internal sehingga proses ingest dan pemrosesan perlu dilakukan kembali.



\## 22. Kesimpulan



Proyek ini berhasil mengimplementasikan pemrosesan Big Data menggunakan integrasi Hadoop dan Apache Spark dalam lingkungan Docker Compose.



Dataset Global Fashion Retail Sales dengan 6.416.827 baris berhasil dimasukkan ke HDFS, diproses menggunakan Hadoop MapReduce, dibersihkan menggunakan Apache Spark, dan dianalisis menggunakan Spark SQL serta Spark DataFrame.



Hasil preprocessing menghasilkan 6.416.029 baris data bersih dengan 24 atribut dan disimpan dalam format Parquet.



Tiga pertanyaan bisnis mengenai kontribusi produk, tren penjualan, serta kinerja toko dan retur dianalisis melalui tujuh keluaran agregasi.



Hasil tersebut divisualisasikan melalui Jupyter Notebook untuk memberikan informasi dan wawasan bisnis berdasarkan karakteristik dataset.



\## 23. Referensi



1\. Global Fashion Retail Sales — Kaggle.



&#x20;  https://www.kaggle.com/datasets/ricgomes/global-fashion-retail-sales



2\. Creative Commons Attribution 4.0 International.



&#x20;  https://creativecommons.org/licenses/by/4.0/



3\. Apache Hadoop Documentation.



&#x20;  https://hadoop.apache.org/docs/r3.4.2/



4\. Apache Spark Documentation.



&#x20;  https://spark.apache.org/docs/3.5.9/



5\. Apache Parquet.



&#x20;  https://parquet.apache.org/



6\. Docker Documentation.



&#x20;  https://docs.docker.com/



7\. Jupyter Notebook.



&#x20;  https://jupyter.org/



\---



Proyek Ujian Akhir Semester Analisis Big Data



Program Studi S1 Sains Data



Fakultas Matematika dan Ilmu Pengetahuan Alam



Universitas Negeri Surabaya



2026



