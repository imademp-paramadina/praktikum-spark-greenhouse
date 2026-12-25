import shutil
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

proyek = Path(__file__).resolve().parent
sumber = proyek / "data" / "uji_watermark_125103036"
urutan = [
    "01_awal.csv",
    "02_berikut.csv",
    "03_berikut.csv",
    "04_berikut.csv",
    "05_terlambat.csv",
]

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("Greenhouse_Watermark_125103036")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

skema = """
    waktu TIMESTAMP, id_sensor STRING, lokasi STRING, suhu DOUBLE,
    kelembapan DOUBLE, cahaya INT, kelembapan_tanah DOUBLE
"""

def uji(pakai_watermark):
    sesi = Path(tempfile.mkdtemp(prefix="uji_wm_", dir=proyek / "data"))
    masuk = sesi / "masuk"
    masuk.mkdir()

    aliran = (
        spark.readStream.schema(skema)
        .option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .option("maxFilesPerTrigger", 1)
        .csv(masuk.as_uri())
        .filter("lokasi = 'GH-A' AND suhu IS NOT NULL AND suhu <> -999")
    )

    if pakai_watermark:
        aliran = aliran.withWatermark("waktu", "10 minutes")

    hitungan = aliran.groupBy(
        F.window("waktu", "10 minutes").alias("jendela")
    ).count()

    # Simpan hitungan terakhir yang dilaporkan untuk jendela sasaran.
    terakhir = {}

    def catat(batch, batch_id):
        for baris in batch.select("jendela.start", "count").collect():
            terakhir[baris["start"]] = baris["count"]

    kueri = (
        hitungan.writeStream
        .outputMode("update")
        .foreachBatch(catat)
        .option("checkpointLocation", (sesi / "checkpoint").as_uri())
        .start()
    )

    from datetime import datetime
    sasaran = datetime(2026, 9, 1, 0, 0)
    mode = "Dengan watermark 10 menit" if pakai_watermark else "Tanpa watermark"
    print(f"\nNIM 125103036 | {mode} | GH-A 00.00–00.10")

    try:
        for nama in urutan:
            sementara = sesi / nama
            shutil.copyfile(sumber / nama, sementara)
            sementara.replace(masuk / nama)
            kueri.processAllAvailable()
            print(f"{nama:20} | hitungan terakhir: {terakhir.get(sasaran)}")
    finally:
        kueri.stop()

    return terakhir.get(sasaran)

try:
    dengan = uji(True)
    tanpa = uji(False)
    print("\nNIM 125103036 | Hasil uji GH-A, 1 September 2026, 00.00–00.10")
    print("Dengan watermark 10 menit:", dengan)
    print("Tanpa watermark          :", tanpa)
finally:
    spark.stop()