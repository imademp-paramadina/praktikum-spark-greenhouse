import csv
from pathlib import Path

proyek = Path(__file__).resolve().parent
sumber = proyek / "data" / "potongan_125103036" / "sensor_01.csv"
tujuan = proyek / "data" / "uji_watermark_125103036"
tujuan.mkdir(parents=True, exist_ok=True)

# Urutan daftar ini adalah urutan pengiriman ke Spark.
jadwal = [
    ("01_awal.csv",      "00:00:00", "00:05:00"),
    ("02_berikut.csv",   "00:10:00", "00:20:00"),
    ("03_berikut.csv",   "00:20:00", "00:30:00"),
    ("04_berikut.csv",   "00:30:00", "00:40:00"),
    ("05_terlambat.csv", "00:05:00", "00:10:00"),
]

with sumber.open(encoding="utf-8-sig", newline="") as berkas:
    pembaca = csv.DictReader(berkas)
    kolom = pembaca.fieldnames
    baris_uji = [
        baris for baris in pembaca
        if baris["lokasi"] == "GH-A"
        and "2026-09-01 00:00:00" <= baris["waktu"] < "2026-09-01 00:40:00"
    ]

print("NIM 125103036 | Bagian C | Urutan kedatangan data GH-A")
for nama, awal, akhir in jadwal:
    bagian = [b for b in baris_uji if awal <= b["waktu"][11:19] < akhir]
    with (tujuan / nama).open("w", encoding="utf-8", newline="") as keluaran:
        penulis = csv.DictWriter(keluaran, fieldnames=kolom)
        penulis.writeheader()
        penulis.writerows(bagian)

    valid = sum(b["suhu"] != "" and float(b["suhu"]) != -999 for b in bagian)
    print(f"{nama} | {awal} s.d. sebelum {akhir} | {len(bagian)} baris | {valid} suhu valid")