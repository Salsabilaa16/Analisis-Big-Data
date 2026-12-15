
import pandas as pd
from pathlib import Path

path = Path(__file__).resolve().parents[1] / "data" / "transactions.csv"

print("=" * 60)
print("AUDIT DATASET GLOBAL FASHION RETAIL")
print("=" * 60)

print("\nNama file:", path.name)
print("Ukuran file (MB):", round(path.stat().st_size / 1_000_000, 2))

total_rows = 0
missing = None
transaction_types = {}
currencies = {}
min_date = None
max_date = None

# Membaca bertahap agar penggunaan RAM lebih ringan
for chunk in pd.read_csv(path, chunksize=200_000):

    total_rows += len(chunk)

    if missing is None:
        missing = chunk.isna().sum()
        columns = chunk.columns.tolist()
        print("\nJumlah kolom:", len(columns))
        print("\nDaftar kolom:")
        for i, col in enumerate(columns, 1):
            print(f"{i}. {col}")

        print("\nContoh data:")
        print(chunk.head(3).to_string(index=False))
    else:
        missing = missing.add(chunk.isna().sum())

    for key, value in chunk["Transaction Type"].value_counts().items():
        transaction_types[key] = transaction_types.get(key, 0) + int(value)

    for key, value in chunk["Currency"].value_counts().items():
        currencies[key] = currencies.get(key, 0) + int(value)

    dates = pd.to_datetime(chunk["Date"], errors="coerce")

    if dates.notna().any():
        current_min = dates.min()
        current_max = dates.max()

        if min_date is None or current_min < min_date:
            min_date = current_min

        if max_date is None or current_max > max_date:
            max_date = current_max

print("\n" + "=" * 60)
print("HASIL AUDIT")
print("=" * 60)

print("\nJumlah baris:", total_rows)
print("Jumlah kolom:", len(columns))

print("\nMissing Value:")
print(missing.to_string())

print("\nPersentase Missing Value:")
print((missing / total_rows * 100).round(4).to_string())

print("\nJenis Transaksi:")
for key, value in transaction_types.items():
    print(key, ":", value)

print("\nJenis Mata Uang:")
for key, value in currencies.items():
    print(key, ":", value)

print("\nTanggal awal:", min_date)
print("Tanggal akhir:", max_date)

print("\nAUDIT SELESAI")
