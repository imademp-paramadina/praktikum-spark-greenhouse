# Praktikum Apache Spark — Analisis Sensor Greenhouse

Nama: I Made Mayudi Putra  
NIM: 125103036  
Mata kuliah: Pengelolaan Data Berskala Besar  
Cakupan: Bagian A (Spark SQL dan DataFrame), Bagian B (rencana eksekusi dan pengukuran input), Bagian C (Structured Streaming), dan Bagian D (regresi linear dengan MLlib).

## Lingkungan praktikum

Pengujian dilakukan di Windows menggunakan PowerShell, Python 3.15, Java 21, dan PySpark 4.3.0. Untuk menulis Parquet di Windows, lingkungan praktikum menggunakan komponen Hadoop 3.5.0. Variabel `HADOOP_HOME` mengarah ke folder Hadoop yang berisi `bin`, dan folder `bin` tersebut tersedia di `PATH`.

## 1. Siapkan proyek

Unduh atau clone repositori, kemudian buka PowerShell di folder yang berisi kelima skrip Python. Jalankan perintah berikut untuk membuat lingkungan Python dan folder data.

```powershell
py -3.15 -m venv .venv
.\.venv\Scripts\python.exe -m pip install pyspark==4.3.0
New-Item -ItemType Directory -Force data | Out-Null
```

## 2. Buat dataset dan jalankan bagian A

Dataset sintetis mencakup 20 sensor selama 3 hari dengan interval 30 detik. Seed `125103036` digunakan agar data dapat dibuat ulang.

```powershell
.\.venv\Scripts\python.exe .\buat_sensor_csv.py --sensor 20 --hari 3 --interval 30 --seed 125103036 --output .\data\sensor_tugas.csv
.\.venv\Scripts\python.exe .\a1_baca_sensor.py
.\.venv\Scripts\python.exe .\a2_analisis_sensor.py
```

A1 membaca 172.800 baris, menemukan 518 nilai suhu kosong, dan menghasilkan folder `data/sensor_tugas_parquet`. A2 memakai data Parquet tersebut untuk menjawab tiga pertanyaan analisis. Pemeriksaan kesamaan hasil DataFrame dan SQL menghasilkan `True`.

## 3. Jalankan bagian B

Rencana eksekusi Parquet ditampilkan pada akhir `a2_analisis_sensor.py`. Untuk menampilkan rencana eksekusi kueri yang sama pada CSV, jalankan:

```powershell
.\.venv\Scripts\python.exe .\b_analisis_csv.py
```

Ukur input CSV dan Parquet secara bergantian:

```powershell
.\.venv\Scripts\python.exe .\b_ukur_input.py csv
```

Buka alamat Spark UI yang tercetak di terminal, pilih tab **Stages**, lalu catat nilai **Input**. Setelah selesai, kembali ke PowerShell dan tekan Enter. Ulangi pengukuran untuk Parquet:

```powershell
.\.venv\Scripts\python.exe .\b_ukur_input.py parquet
```

## Hasil pengujian

| Pengukuran | CSV | Parquet |
|---|---:|---:|
| Ukuran data tersimpan | 9.014.562 byte | 1.393.012 byte |
| Input yang dibaca untuk kueri A2.2 | 9.094.801 byte | 159.088 byte |

Pada pengujian ini, Parquet mengurangi ukuran penyimpanan sebesar 84,55% dan jumlah byte yang dibaca untuk kueri A2.2 sebesar 98,25%.

## 4. Bagian C — Structured Streaming

Bagian C menggunakan dataset yang sama dengan A2.1 untuk menghitung rata-rata suhu valid per lokasi dalam jendela satu jam. Jalankan bagian A terlebih dahulu sampai `data\sensor_tugas.csv` tersedia. Gunakan PowerShell dari folder utama repositori, tempat `.venv` berada.

### Siapkan folder sesuai jalur yang digunakan skrip

```powershell
New-Item -ItemType Directory -Force .\praktik-sparksql-pertemuan11\data | Out-Null
New-Item -ItemType Directory -Force .\praktik-streaming-pertemuan12 | Out-Null
Copy-Item .\data\sensor_tugas.csv .\praktik-sparksql-pertemuan11\data\
Copy-Item .\c1_*.py, .\c2_*.py, .\c3_*.py, .\c4_*.py .\praktik-streaming-pertemuan12\
Set-Location .\praktik-streaming-pertemuan12
```

### Jalankan analisis dan uji watermark

Jalankan perintah berikut secara berurutan. Saat `c2_stream_suhu.py` meminta konfirmasi, tekan Enter untuk mengirim berkas berikutnya hingga keenam berkas selesai.

```powershell
..\.venv\Scripts\python.exe .\c1_siapkan_stream.py
..\.venv\Scripts\python.exe .\c2_stream_suhu.py
..\.venv\Scripts\python.exe .\c3_siapkan_uji_watermark.py
..\.venv\Scripts\python.exe .\c4_uji_watermark.py
```

### Hasil pengujian

Enam berkas masing-masing memuat 28.800 baris, dengan total 172.800 pembacaan. Jumlah kelompok lokasi–jam bertambah dari 60 pada batch pertama menjadi 120 pada batch kedua dan 360 pada batch terakhir.

| Pemeriksaan | Hasil |
|---|---|
| Perbandingan batch dan streaming | Masing-masing menghasilkan 360 kelompok. Selisih dua arah 0 baris untuk lokasi, awal jam, jumlah pembacaan valid, dan rata-rata suhu hingga dua desimal. |
| Rata-rata suhu per jam tertinggi | GH-E, 3 September 2026 pukul 11.00–12.00, sebesar 32,11 °C dari 480 pembacaan valid. |
| Uji data terlambat di GH-A, pukul 00.00–00.10 | Setelah 40 pembacaan terlambat dikirim, hitungan tetap 40 dengan watermark 10 menit dan bertambah menjadi 80 tanpa watermark. |

## 5. Bagian D — Prediksi suhu 30 detik dengan MLlib

Tujuan analisis adalah memprediksi suhu sensor 30 detik ke depan menggunakan regresi linear. Model memakai tiga fitur yang tersedia pada waktu prediksi, yaitu suhu, kelembapan, dan cahaya saat ini. Pembanding sederhana menggunakan suhu saat ini sebagai prediksi suhu berikutnya.

### Menjalankan skrip di Windows

Jalankan bagian A1 terlebih dahulu agar folder `data\sensor_tugas_parquet` tersedia. Buka PowerShell di folder utama repositori, yaitu folder yang memuat `README.md` dan `.venv`. Perintah berikut menyiapkan struktur folder yang digunakan oleh skrip. Praktikum diuji dengan NumPy 2.5.5.

```powershell
.\.venv\Scripts\python.exe -m pip install numpy==2.5.5
New-Item -ItemType Directory -Force .\praktik-sparksql-pertemuan11\data\sensor_tugas_parquet | Out-Null
Copy-Item .\data\sensor_tugas_parquet\*.parquet .\praktik-sparksql-pertemuan11\data\sensor_tugas_parquet\ -Force
New-Item -ItemType Directory -Force .\praktik-mllib-pertemuan13 | Out-Null
Copy-Item .\d1_regresi_suhu.py .\praktik-mllib-pertemuan13\ -Force
.\.venv\Scripts\python.exe .\praktik-mllib-pertemuan13\d1_regresi_suhu.py
```

### Pembentukan target dan pembagian data

Setiap pengamatan dipasangkan dengan suhu berikutnya dari sensor yang sama. Pasangan dipakai jika selisih waktunya tepat 30 detik dan kedua nilai suhu valid. Dari 172.800 baris sumber diperoleh 171.031 pasangan valid.

| Kelompok | Periode | Jumlah pasangan |
|---|---|---:|
| Latih | Pengamatan dan target pada 1–2 September 2026 | 113.979 |
| Lintas batas | Pengamatan pada 2 September pukul 23.59.30 dan target pada 3 September pukul 00.00.00 | 20 |
| Uji | Pengamatan dan target pada 3 September 2026 | 57.032 |

Sebanyak 20 pasangan lintas batas disisihkan. Model dilatih hanya dengan data latih. Suhu masa depan digunakan sebagai target dan tidak dimasukkan sebagai fitur.

### Hasil evaluasi

| Metrik pada 57.032 pasangan uji | Regresi linear | Pembanding suhu saat ini | Penurunan galat |
|---|---:|---:|---:|
| RMSE | 0,4900 °C | 0,5657 °C | 13,38% |
| MAE | 0,3917 °C | 0,4508 °C | 13,11% |

Pada hari pengujian, kesalahan absolut rata-rata model adalah 0,3917 °C, lebih rendah 0,0591 °C dari pembanding. Persentase penurunan dihitung terhadap galat pembanding menggunakan angka yang ditampilkan. Hasil ini berlaku untuk dataset sintetis dan periode uji tersebut.
