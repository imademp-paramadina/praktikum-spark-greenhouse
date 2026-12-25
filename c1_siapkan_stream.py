import csv
from itertools import islice
from pathlib import Path

proyek = Path(__file__).resolve().parent
sumber = proyek.parent / "praktik-sparksql-pertemuan11" / "data" / "sensor_tugas.csv"
tujuan = proyek / "data" / "potongan_125103036"
tujuan.mkdir(parents=True, exist_ok=True)

print("NIM 125103036 | Bagian C | Persiapan data greenhouse")
total = 0
nomor = 0

with sumber.open(encoding="utf-8-sig", newline="") as berkas:
    pembaca = csv.reader(berkas)
    header = next(pembaca)
    while True:
        baris = list(islice(pembaca, 28800))
        if not baris:
            break

        nomor += 1
        hasil = tujuan / f"sensor_{nomor:02d}.csv"
        with hasil.open("w", encoding="utf-8", newline="") as keluaran:
            penulis = csv.writer(keluaran)
            penulis.writerow(header)
            penulis.writerows(baris)

        total += len(baris)
        print(f"{hasil.name} | {len(baris)} baris | {baris[0][0]} s.d. {baris[-1][0]}")

print(f"Total: {nomor} berkas, {total} baris data")