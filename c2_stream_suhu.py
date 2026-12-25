import shutil
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

proyek = Path(__file__).resolve().parent
sumber = proyek / "data" / "potongan_125103036"
berkas = [sumber / f"sensor_{i:02d}.csv" for i in range(1, 7)]

# Folder baru setiap kali skrip dijalankan agar pengujian dimulai dari batch pertama.
sesi = Path(tempfile.mkdtemp(prefix="stream_", dir=proyek / "data"))
masuk = sesi / "masuk"
masuk.mkdir()

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Greenhouse_C_125103036")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

skema = """
    waktu TIMESTAMP, id_sensor STRING, lokasi STRING, suhu DOUBLE,
    kelembapan DOUBLE, cahaya INT, kelembapan_tanah DOUBLE
"""

aliran = (
    spark.readStream.schema(skema)
    .option("header", True)
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .option("maxFilesPerTrigger", 1)
    .csv(masuk.as_uri())
)

per_jam = (
    aliran.filter(F.col("suhu").isNotNull() & (F.col("suhu") != -999))
    .groupBy("lokasi", F.window("waktu", "1 hour").alias("periode"))
    .agg(F.avg("suhu").alias("rata_suhu"), F.count("*").alias("jumlah_valid"))
)

kueri = (
    per_jam.writeStream
    .format("memory")
    .queryName("suhu_per_jam")
    .outputMode("complete")
    .option("checkpointLocation", (sesi / "checkpoint").as_uri())
    .start()
)

try:
    for nomor, asal in enumerate(berkas, start=1):
        # Selesaikan penyalinan sebelum berkas terlihat oleh Spark.
        sementara = sesi / asal.name
        shutil.copyfile(asal, sementara)
        sementara.replace(masuk / asal.name)
        kueri.processAllAvailable()

        hasil = spark.table("suhu_per_jam")
        print(f"\nNIM 125103036 | Bagian C | Berkas {nomor}/6 | {asal.name}")
        print("Batch ID Spark:", kueri.lastProgress["batchId"])
        print("Jumlah pasangan lokasi dan jendela satu jam:", hasil.count())

        hasil.orderBy(F.desc("rata_suhu"), "lokasi", "periode").select(
            "lokasi",
            F.col("periode.start").alias("awal_jam"),
            F.round("rata_suhu", 2).alias("rata_suhu"),
            "jumlah_valid"
        ).show(5, truncate=False)

        if nomor < len(berkas):
            input("Tekan Enter saat siap memasukkan berkas berikutnya...")

    sumber_batch = (
        proyek.parent / "praktik-sparksql-pertemuan11" / "data" / "sensor_tugas.csv"
    )
    data_batch = (
        spark.read.schema(skema)
        .option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .csv(sumber_batch.as_uri())
    )

    batch = (
        data_batch.filter("suhu IS NOT NULL AND suhu <> -999")
        .groupBy("lokasi", F.window("waktu", "1 hour").alias("periode"))
        .agg(F.avg("suhu").alias("rata_suhu"), F.count("*").alias("jumlah_valid"))
    )

    def kolom_pembanding(df):
        return df.select(
            "lokasi",
            F.col("periode.start").alias("awal_jam"),
            "jumlah_valid",
            F.round("rata_suhu", 2).alias("rata_suhu_2_desimal"),
        )

    hasil_batch = kolom_pembanding(batch)
    hasil_stream = kolom_pembanding(spark.table("suhu_per_jam"))

    print("\nNIM 125103036 | Verifikasi seluruh kelompok A2.1 dan C")
    print("Jumlah kelompok batch               :", hasil_batch.count())
    print("Jumlah kelompok streaming           :", hasil_stream.count())
    print("Baris batch tanpa kecocokan di stream:", hasil_batch.exceptAll(hasil_stream).count())
    print("Baris stream tanpa kecocokan di batch:", hasil_stream.exceptAll(hasil_batch).count())
finally:
    kueri.stop()
    spark.stop()