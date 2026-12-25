# Praktikum Apache Spark — Analisis Sensor Greenhouse

Nama: I Made Mayudi Putra  
NIM: 125103036  
Mata kuliah: Pengelolaan Data Berskala Besar  
Cakupan: Bagian A (Spark SQL dan DataFrame), Bagian B (rencana eksekusi dan pengukuran input), Bagian C (Structured Streaming), Bagian D (regresi linear dengan MLlib), dan Bagian E (temuan, saran tindakan, batas kesimpulan, dan perbandingan metode).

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

## 6. Bagian E — Informasi yang dihasilkan

### E1. Temuan utama

1. **Pola suhu GH-E.** Sebanyak 2.077 dari 34.385 pembacaan valid di GH-E (6,04%) melampaui 32 °C. Dari 2.077 pembacaan tersebut, 1.651 (79,49%) terjadi pukul 11.00–13.00.
2. **Pembacaan CSV dan Parquet.** Untuk kueri A2.2, Spark membaca 9.094.801 byte dari CSV dan 159.088 byte dari Parquet. Pengurangan volume input mencapai 98,25%.
3. **Data terlambat.** Pada uji GH-A pukul 00.00–00.10, 40 pembacaan valid tambahan dikirim setelah jendela ditutup oleh watermark 10 menit. Hitungan akhir dengan watermark tetap 40, sedangkan tanpa watermark menjadi 80.
4. **Prediksi suhu.** Pada 57.032 pasangan uji, model regresi linear menurunkan MAE dari 0,4508 °C menjadi 0,3917 °C dan RMSE dari 0,5657 °C menjadi 0,4900 °C dibandingkan dengan prediksi menggunakan suhu terakhir.

### E2. Saran tindakan dan ukuran keberhasilan

- **Pemantauan GH-E.** Uji peringatan suhu di atas 32 °C pada pukul 11.00–13.00. Catat waktu peringatan dan pemeriksaan petugas. Target awal yang diusulkan adalah 90% peringatan diperiksa dalam lima menit.
- **Analisis rutin.** Gunakan Parquet untuk kueri suhu per lokasi. Periksa bahwa jumlah pembacaan valid dan jumlah suhu di atas 32 °C cocok dengan hasil CSV di setiap lokasi, kemudian bandingkan `inputBytes`. Penghematan 98,25% pada praktikum menjadi acuan pengujian berikutnya.

### E3. Batas kesimpulan

Dataset sintetis mencakup tiga hari. Penerapan pola suhu GH-E di lapangan memerlukan pengamatan lebih panjang dan data kondisi tanaman. Penghematan Parquet diukur pada kueri yang memakai dua dari tujuh kolom. Hasil watermark bergantung pada urutan kedatangan data. Model prediksi diuji pada satu hari dengan horizon 30 detik.

### E4. Uji ulang MapReduce, Hive, RDD, dan DataFrame

Keempat metode menjawab pertanyaan yang sama pada `data/sensor_tugas.csv`: berapa banyak pembacaan suhu valid di setiap lokasi, dan berapa yang melebihi 32 °C? Suhu kosong dan kode galat `-999` dikeluarkan. Berkas sumber memuat 172.800 pembacaan.

| Berkas | Fungsi |
|---|---|
| [`e4_rdd_dataframe.py`](./e4_rdd_dataframe.py) | Menghitung hasil RDD dan DataFrame serta memeriksa kesamaan keduanya. |
| [`GreenhouseMapReduce.java`](./GreenhouseMapReduce.java) | Menjalankan mapper dan reducer Hadoop dalam mode lokal. |
| [`e4_hive_greenhouse.sql`](./e4_hive_greenhouse.sql) | Membuat tabel eksternal Hive, memeriksa jumlah baris, dan menghitung hasil per lokasi. |

#### Menjalankan RDD, DataFrame, dan MapReduce di Windows

Jalankan dari folder utama repositori setelah `data/sensor_tugas.csv` dibuat pada bagian A. Gunakan lingkungan Java dan Hadoop Windows yang sudah disiapkan untuk praktikum.

```powershell
.\.venv\Scripts\python.exe .\e4_rdd_dataframe.py

$jars = '.\.venv\Lib\site-packages\pyspark\jars\*'
javac -encoding UTF-8 -cp $jars .\GreenhouseMapReduce.java
$keluaran = 'hasil_mapreduce_' + (Get-Date -Format 'yyyyMMdd_HHmmss')
java -cp ".;$jars" GreenhouseMapReduce 'data/sensor_tugas.csv' $keluaran
Get-Content "$keluaran\part-r-00000"
```

#### Menjalankan kueri Hive

Praktikum menggunakan container Apache Hive 4.0.0 dengan HiveServer2. Melalui tab **Files** di Docker Desktop, salin `sensor_tugas.csv` dan `e4_hive_greenhouse.sql` dari laptop ke `/tmp` di dalam container. Kemudian jalankan dari tab **Exec**:

```sh
mkdir -p /tmp/greenhouse_e4_125103036
cp /tmp/sensor_tugas.csv /tmp/greenhouse_e4_125103036/
/opt/hive/bin/beeline -u 'jdbc:hive2://localhost:10000/default' -n hive -f /tmp/e4_hive_greenhouse.sql
```

#### Hasil perbandingan

| Lokasi | Pembacaan valid pada setiap metode | Suhu > 32 °C pada setiap metode |
|---|---:|---:|
| GH-A | 34.383 | 221 |
| GH-B | 34.377 | 1.616 |
| GH-C | 34.380 | 1.032 |
| GH-D | 34.398 | 985 |
| GH-E | 34.385 | 2.077 |
| **Total** | **171.923** | **5.931** |

Seluruh 10 nilai yang dibandingkan (dua hitungan × lima lokasi) cocok pada keempat metode. Pengujian ini memverifikasi kesamaan hasil agregasi. Waktu eksekusi keempat metode belum diukur dalam kondisi yang seragam.
